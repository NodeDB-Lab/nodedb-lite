// SPDX-License-Identifier: Apache-2.0
//! Shared helpers reused across join variants.

use std::collections::{HashMap, HashSet};

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_physical::physical_plan::{ANTI_NULL_AWARE_CORRELATED_JOIN, SCALAR_LEFT_JOIN};
use nodedb_query::join_match::{JoinBuckets, MatchScratch};
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::document_ops::history_reads::{ScanRead, scan_at};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

// ─── Collection scan ─────────────────────────────────────────────────────────

/// Scan every row of a document collection at `scope`, each as a
/// column-keyed map.
///
/// A bitemporal collection reads its history at the cut `scope` names. A
/// scope `read_cut` refuses answers that error.
pub async fn scan_collection<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    Ok(scan_collection_with_columns(engine, collection, scope)
        .await?
        .1)
}

pub(crate) async fn scan_collection_with_columns<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<(Vec<String>, Vec<HashMap<String, Value>>), LiteError> {
    let result = scan_at(engine, collection, ScanRead::whole(scope)).await?;
    Ok((result.columns.clone(), rows_to_maps(result)))
}

/// Convert a QueryResult into a list of column-keyed maps.
pub fn rows_to_maps(result: QueryResult) -> Vec<HashMap<String, Value>> {
    let columns = result.columns;
    result
        .rows
        .into_iter()
        .map(|row| {
            columns
                .iter()
                .zip(row)
                .map(|(col, val)| (col.clone(), val))
                .collect()
        })
        .collect()
}

// ─── Filter application ───────────────────────────────────────────────────────

pub fn decode_filters(bytes: &[u8]) -> Result<Vec<ScanFilter>, LiteError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
        detail: format!("decode join filters: {e}"),
    })
}

pub fn apply_filters(
    rows: Vec<HashMap<String, Value>>,
    filters: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    apply_rls_and_filters(rows, &[], filters, crs)
}

/// Filter `rows` by evaluating `rls` fail-closed before `filters`.
pub fn apply_rls_and_filters(
    rows: Vec<HashMap<String, Value>>,
    rls: &[ScanFilter],
    filters: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    if rls.is_empty() && filters.is_empty() {
        return Ok(rows);
    }
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        let doc = Value::Object(row);
        if ScanFilter::rls_then_where_value(rls, filters, &doc, crs)?
            && let Value::Object(row) = doc
        {
            kept.push(row);
        }
    }
    Ok(kept)
}

// ─── Join key extraction ──────────────────────────────────────────────────────

pub fn join_key(row: &HashMap<String, Value>, cols: &[String]) -> Vec<Value> {
    cols.iter()
        .map(|c| row.get(c).cloned().unwrap_or(Value::Null))
        .collect()
}

/// `rows` filed by their key over `keys`, numbered by position. A row with
/// a NULL key component files nowhere and matches no row.
pub(crate) fn file_rows(rows: &[HashMap<String, Value>], keys: &[String]) -> JoinBuckets {
    let mut buckets = JoinBuckets::default();
    for (index, row) in rows.iter().enumerate() {
        buckets.insert(index, join_key(row, keys));
    }
    buckets
}

// ─── Merge rows ───────────────────────────────────────────────────────────────

/// Merge left and right rows, right-side keys prefixed by alias if non-empty.
pub fn merge_rows(
    left: &HashMap<String, Value>,
    right: &HashMap<String, Value>,
    right_alias: Option<&str>,
) -> HashMap<String, Value> {
    let mut out = left.clone();
    for (k, v) in right {
        let key = match right_alias {
            Some(alias) if !alias.is_empty() => format!("{alias}.{k}"),
            _ => k.clone(),
        };
        out.insert(key, v.clone());
    }
    out
}

// ─── Projection ───────────────────────────────────────────────────────────────

pub fn apply_projection(
    rows: Vec<HashMap<String, Value>>,
    projection: &[JoinProjection],
) -> Vec<HashMap<String, Value>> {
    if projection.is_empty() {
        return rows;
    }
    rows.into_iter()
        .map(|row| {
            projection
                .iter()
                .map(|p| {
                    let val = row.get(&p.source).cloned().unwrap_or(Value::Null);
                    (p.output.clone(), val)
                })
                .collect()
        })
        .collect()
}

// ─── QueryResult conversion ───────────────────────────────────────────────────

/// Convert a list of maps to a QueryResult with stable column order.
pub fn maps_to_result(rows: Vec<HashMap<String, Value>>) -> QueryResult {
    maps_to_result_with_columns(rows, Vec::new())
}

pub fn maps_to_result_with_columns(
    rows: Vec<HashMap<String, Value>>,
    columns: Vec<String>,
) -> QueryResult {
    maps_to_result_with_projection(rows, columns, &[])
}

pub(super) fn columns_with_rows(
    columns: &[String],
    rows: &[HashMap<String, Value>],
) -> Vec<String> {
    columns
        .iter()
        .chain(rows.iter().flat_map(|row| row.keys()))
        .collect::<HashSet<_>>()
        .into_iter()
        .cloned()
        .collect()
}

pub(crate) fn maps_to_result_with_projection(
    rows: Vec<HashMap<String, Value>>,
    columns: Vec<String>,
    projection: &[JoinProjection],
) -> QueryResult {
    if !projection.is_empty() {
        let columns = projection
            .iter()
            .map(|column| column.output.clone())
            .collect();
        let rows = rows
            .into_iter()
            .map(|row| {
                projection
                    .iter()
                    .map(|column| row.get(&column.source).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        return QueryResult {
            columns,
            rows,
            rows_affected: 0,
            command: None,
        };
    }
    let mut columns = columns_with_rows(&columns, &rows);
    columns.sort();
    let result_rows = rows
        .into_iter()
        .map(|mut row| {
            columns
                .iter()
                .map(|col| row.remove(col).unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    QueryResult {
        columns,
        rows: result_rows,
        rows_affected: 0,
        command: None,
    }
}

/// Execute an equi-join without predicates.
pub fn hash_join(
    build_side: Vec<HashMap<String, Value>>,
    probe_side: Vec<HashMap<String, Value>>,
    build_keys: &[String],
    probe_keys: &[String],
    join_type: &str,
    right_alias: Option<&str>,
    limit: usize,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let crs = CrsContext::builtin_only();
    let spec = super::spec::JoinSpec {
        join_type,
        limit,
        ..Default::default()
    };
    let mut stage = super::emission::JoinEmission::new(&spec, &crs, &[], None);
    let mut output = Vec::new();
    hash_join_into(
        &build_side,
        &probe_side,
        build_keys,
        probe_keys,
        right_alias,
        &mut stage,
        &mut |row| {
            output.push(row);
            output.len() >= limit
        },
    )?;
    Ok(output)
}

/// Whether the physical join `join_type` decides each outer row from every
/// build row its key reaches: a scalar left join counts them, and a
/// correlated `NOT IN` reads each group's NULL facts. The hash probe
/// answers both.
pub(super) fn reads_key_groups(join_type: &str) -> bool {
    matches!(
        join_type,
        SCALAR_LEFT_JOIN | ANTI_NULL_AWARE_CORRELATED_JOIN
    )
}

pub(super) fn hash_join_into(
    build: &[HashMap<String, Value>],
    probe: &[HashMap<String, Value>],
    build_keys: &[String],
    probe_keys: &[String],
    right_alias: Option<&str>,
    stage: &mut super::emission::JoinEmission<'_, '_>,
    emit: &mut impl FnMut(HashMap<String, Value>) -> bool,
) -> Result<(), LiteError> {
    match stage.join_type() {
        super::null_aware::NULL_AWARE_ANTI => {
            return super::null_aware::hash_join_into(
                build,
                probe,
                build_keys,
                probe_keys,
                right_alias,
                stage,
                emit,
            );
        }
        ANTI_NULL_AWARE_CORRELATED_JOIN => {
            return super::null_aware_correlated::hash_join_into(
                build, probe, build_keys, probe_keys, stage, emit,
            );
        }
        SCALAR_LEFT_JOIN => {
            return super::scalar_cross::scalar_left_into(
                build,
                probe,
                build_keys,
                probe_keys,
                right_alias,
                stage,
                emit,
            );
        }
        _ => {}
    }
    let buckets = file_rows(build, build_keys);
    let mut scratch = MatchScratch::default();
    let mut matched_build = vec![false; build.len()];
    for left in probe {
        // The hits are the build rows whose keys order `Equal` with the
        // probe keys under `sql_order`, once each, in build order.
        buckets.matches_into(&join_key(left, probe_keys), &mut scratch);
        let semi = stage.join_type() == "semi";
        let anti = stage.join_type() == "anti";
        if (semi || anti) && !stage.has_residual() {
            let matched = !scratch.hits.is_empty();
            if ((semi && matched) || (anti && !matched)) && stage.emit(left.clone(), emit)? {
                return Ok(());
            }
            continue;
        }
        let mut matched = false;
        for &index in &scratch.hits {
            let Some(right) = build.get(index) else {
                continue;
            };
            let Some(row) = stage.accept(merge_rows(left, right, right_alias))? else {
                continue;
            };
            matched = true;
            if let Some(flag) = matched_build.get_mut(index) {
                *flag = true;
            }
            if !semi && !anti && stage.emit(row, emit)? {
                return Ok(());
            }
        }
        if semi && matched && stage.emit(left.clone(), emit)? {
            return Ok(());
        }
        if !matched
            && super::scalar_cross::emits_unmatched_left(stage.join_type())
            && stage.emit(left.clone(), emit)?
        {
            return Ok(());
        }
    }
    if matches!(stage.join_type(), "right" | "full") {
        for (index, row) in build.iter().enumerate() {
            if !matched_build[index]
                && stage.emit(merge_rows(&HashMap::new(), row, right_alias), emit)?
            {
                return Ok(());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    /// The fixture of the join match rule: `'5'`, 5, 5.0, `'5.0'`, `'abc'`,
    /// NULL.
    fn fixture() -> Vec<Value> {
        vec![
            text("5"),
            Value::Integer(5),
            Value::Float(5.0),
            text("5.0"),
            text("abc"),
            Value::Null,
        ]
    }

    /// One build row per fixture value, numbered by position.
    fn build_rows() -> Vec<HashMap<String, Value>> {
        fixture()
            .into_iter()
            .zip(0i64..)
            .map(|(k, id)| {
                [("k".to_owned(), k), ("id".to_owned(), Value::Integer(id))]
                    .into_iter()
                    .collect()
            })
            .collect()
    }

    fn probe_row(k: Value) -> HashMap<String, Value> {
        [("p".to_owned(), k)].into_iter().collect()
    }

    fn join(probe: Vec<HashMap<String, Value>>, join_type: &str) -> Vec<HashMap<String, Value>> {
        hash_join(
            build_rows(),
            probe,
            &["k".into()],
            &["p".into()],
            join_type,
            Some("r"),
            usize::MAX,
        )
        .expect("join")
    }

    /// The build ids an inner join pairs with a probe of `k`.
    fn matched_ids(k: Value) -> Vec<i64> {
        join(vec![probe_row(k)], "inner")
            .iter()
            .filter_map(|row| match row.get("r.id") {
                Some(Value::Integer(id)) => Some(*id),
                _ => None,
            })
            .collect()
    }

    /// A probe pairs with the build rows `sql_order` reports equal.
    #[test]
    fn a_hash_join_matches_by_sql_order() {
        assert_eq!(matched_ids(Value::Integer(5)), vec![1, 2]);
        assert_eq!(matched_ids(Value::Float(5.0)), vec![1, 2]);
        assert_eq!(matched_ids(text("5")), vec![0]);
        assert_eq!(matched_ids(text("5.0")), vec![3]);
        assert_eq!(matched_ids(text("abc")), vec![4]);
        assert!(matched_ids(Value::Null).is_empty());
        assert!(matched_ids(Value::Bool(true)).is_empty());
    }

    /// Semi and anti joins read whether any build row matches.
    #[test]
    fn semi_and_anti_read_any_match() {
        let probes = || {
            vec![
                probe_row(text("5")),
                probe_row(text("xyz")),
                probe_row(Value::Null),
            ]
        };
        assert_eq!(join(probes(), "semi"), vec![probe_row(text("5"))]);
        assert_eq!(
            join(probes(), "anti"),
            vec![probe_row(text("xyz")), probe_row(Value::Null)]
        );
    }

    /// A right join null-extends exactly the build rows no probe matches.
    #[test]
    fn a_right_join_flags_each_matched_build_row() {
        let rows = join(vec![probe_row(text("5"))], "right");
        let unmatched: Vec<&Value> = rows
            .iter()
            .filter(|row| !row.contains_key("p"))
            .filter_map(|row| row.get("r.id"))
            .collect();
        assert_eq!(
            unmatched,
            vec![
                &Value::Integer(1),
                &Value::Integer(2),
                &Value::Integer(3),
                &Value::Integer(4),
                &Value::Integer(5),
            ]
        );
    }
}
