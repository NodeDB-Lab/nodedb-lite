// SPDX-License-Identifier: Apache-2.0
//! Shared helpers reused across join variants.

use std::collections::{HashMap, HashSet};

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_physical::physical_plan::{ANTI_NULL_AWARE_CORRELATED_JOIN, SCALAR_LEFT_JOIN};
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
    if filters.is_empty() {
        return Ok(rows);
    }
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        let doc = Value::Object(row);
        if ScanFilter::all_match_value(filters, &doc, crs)?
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
    let mut buckets: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
    for (index, row) in build.iter().enumerate() {
        if let Some(key) = encoded_join_key(row, build_keys)? {
            buckets.entry(key).or_default().push(index);
        }
    }
    let mut matched_build = vec![false; build.len()];
    for left in probe {
        let key = encoded_join_key(left, probe_keys)?;
        let candidates = key.as_ref().and_then(|key| buckets.get(key));
        let semi = stage.join_type() == "semi";
        let anti = stage.join_type() == "anti";
        if (semi || anti) && !stage.has_residual() {
            let matched = candidates.is_some_and(|indices| !indices.is_empty());
            if ((semi && matched) || (anti && !matched)) && stage.emit(left.clone(), emit)? {
                return Ok(());
            }
            continue;
        }
        let mut matched = false;
        if let Some(candidates) = candidates {
            for &index in candidates {
                let Some(row) = stage.accept(merge_rows(left, &build[index], right_alias))? else {
                    continue;
                };
                matched = true;
                matched_build[index] = true;
                if !semi && !anti && stage.emit(row, emit)? {
                    return Ok(());
                }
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

/// The join identity of `keys` in `row`. `None` when a key component is
/// NULL or missing: `NULL = x` is never true, so the row matches no row.
///
/// The identity is the GROUP BY key encoding over canonical values, the
/// identity Origin's hash join matches on. Numbers equal by exact value
/// share it, whatever their numeric type, so `1` joins `1.0`. Values of
/// different kinds never share it.
pub(in crate::query) fn encoded_join_key(
    row: &HashMap<String, Value>,
    keys: &[String],
) -> Result<Option<Vec<u8>>, LiteError> {
    let values = join_key(row, keys);
    if values.iter().any(|value| matches!(value, Value::Null)) {
        return Ok(None);
    }
    encode_identity(&values).map(Some)
}

/// The join identity of one non-NULL key component. `None` for NULL.
pub(in crate::query) fn encoded_key_component(value: &Value) -> Result<Option<Vec<u8>>, LiteError> {
    match value {
        Value::Null => Ok(None),
        value => encode_identity(std::slice::from_ref(value)).map(Some),
    }
}

fn encode_identity(values: &[Value]) -> Result<Vec<u8>, LiteError> {
    nodedb_query::msgpack_scan::group_key::encode_group_values(values)
        .map(String::into_bytes)
        .map_err(LiteError::from)
}
