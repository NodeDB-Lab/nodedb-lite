// SPDX-License-Identifier: Apache-2.0
//! Read operations for the columnar engine physical visitor.

use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_columnar::VersionCut;
use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_query::ComputedColumn;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::columnar::ColumnType;
use nodedb_types::columnar::schema::TS_SYSTEM;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::{SurrogateBitmap, SystemTimeScope};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::msgpack_helpers::{write_array_header, write_bin};
use crate::query::system_cut::read_cut;
use crate::storage::engine::StorageEngine;

/// Parameters for a columnar scan operation.
pub struct ScanParams {
    pub projection: Vec<String>,
    pub limit: usize,
    pub filters_bytes: Vec<u8>,
    /// Sort keys from the physical plan.
    ///
    /// Only *stored-column* keys can be applied here — this scan sorts
    /// materialized rows by matching a key's column name against the result's
    /// column names, so a computed key (`SortKeySpec::as_column() == None`) has
    /// no name to match and is skipped, exactly as the Origin executor does.
    pub sort_keys: Vec<SortKeySpec>,
    /// The row versions the scan reads. [`scan_cut`] builds it.
    pub cut: VersionCut,
    pub valid_at_ms: Option<i64>,
    pub prefilter: Option<SurrogateBitmap>,
    pub computed_columns: Vec<u8>,
}

/// The version cut a read of `collection` at `scope` selects, per
/// [`read_cut`]. A history read of an unknown collection answers
/// `CollectionNotFound`.
pub fn scan_cut<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<VersionCut, LiteError> {
    let history_read = matches!(
        scope,
        SystemTimeScope::AsOf(_) | SystemTimeScope::AllVersions
    );
    if history_read && engine.columnar.schema(collection)?.is_none() {
        return Err(LiteError::collection_not_found("columnar", collection));
    }
    read_cut(
        "columnar",
        collection,
        scope,
        engine.columnar.is_bitemporal(collection)?,
    )
}

/// Columnar Scan: filters, projection, sort, limit — with bitemporal and
/// prefilter support.
///
/// An all-versions read appends the `_ts_system` column, each version's
/// system-time ordinal, and orders the rows ascending by it.
pub async fn scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    params: ScanParams,
) -> Result<QueryResult, LiteError> {
    let ScanParams {
        projection,
        limit,
        filters_bytes,
        sort_keys,
        cut,
        valid_at_ms,
        prefilter,
        computed_columns,
    } = params;
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    if valid_at_ms.is_some() {
        if !engine.columnar.is_bitemporal(collection)? {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "valid-time reads require bitemporal columnar collection '{collection}'"
                ),
            });
        }
        if !["_ts_valid_from", "_ts_valid_until"]
            .iter()
            .all(|name| schema.columns.iter().any(|column| column.name == *name))
        {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "valid-time reads on columnar collection '{collection}' require _ts_valid_from and _ts_valid_until columns"
                ),
            });
        }
        for column in &schema.columns {
            if matches!(column.name.as_str(), "_ts_valid_from" | "_ts_valid_until")
                && column.column_type != ColumnType::Int64
            {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "valid-time reads on columnar collection '{collection}' require INT64 millisecond bounds; column '{}' has type {}",
                        column.name, column.column_type
                    ),
                });
            }
        }
    }

    let all_versions = matches!(cut, VersionCut::All);
    let mut col_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
    if all_versions && !col_names.iter().any(|n| n == TS_SYSTEM) {
        col_names.push(TS_SYSTEM.to_string());
    }

    let filters: Vec<ScanFilter> = if filters_bytes.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(&filters_bytes).map_err(|e| LiteError::Serialization {
            detail: format!("decode scan filters: {e}"),
        })?
    };

    let computed_cols: Vec<ComputedColumn> = if computed_columns.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(&computed_columns).map_err(|e| LiteError::Serialization {
            detail: format!("decode computed columns: {e}"),
        })?
    };

    // The engine selects each version through the shared visibility rules.
    let mut versions = engine.columnar.scan_versions(collection, cut).await?;
    if all_versions {
        versions.sort_by_key(|row| row.sys_from);
    }
    let stamp_column = all_versions && schema.columns.len() < col_names.len();
    // The prefilter names rows by their integer primary key.
    let pk_index = schema
        .columns
        .iter()
        .position(|column| column.primary_key)
        .unwrap_or(0);
    let raw_rows: Vec<Vec<Value>> = versions
        .into_iter()
        .filter(|row| {
            if let Some(bitmap) = &prefilter
                && let Some(Value::Integer(pk)) = row.values.get(pk_index)
            {
                return bitmap.0.contains(*pk as u32);
            }
            true
        })
        .map(|row| {
            let mut values = row.values;
            if stamp_column {
                values.push(Value::Integer(row.sys_from));
            }
            values
        })
        .collect();
    let public = super::super::columnar_projection::public_storage_rows(
        engine.storage.as_ref(),
        collection,
        &schema,
        QueryResult {
            columns: col_names,
            rows: raw_rows,
            rows_affected: 0,
            command: None,
        },
    )
    .await?;
    let col_names = public.columns;
    let raw_rows = public.rows;
    let crs = engine.crs_context();

    // valid_at_ms filtering: look for _ts_valid_from / _ts_valid_until columns.
    let valid_from_idx = col_names.iter().position(|n| n == "_ts_valid_from");
    let valid_until_idx = col_names.iter().position(|n| n == "_ts_valid_until");

    let mut rows: Vec<Vec<Value>> = Vec::new();
    'row: for row in raw_rows {
        // valid_at_ms filtering.
        if let Some(vat) = valid_at_ms
            && let (Some(vf_idx), Some(vu_idx)) = (valid_from_idx, valid_until_idx)
        {
            let from = validity_bound_ms(collection, "_ts_valid_from", row.get(vf_idx))?;
            let until = validity_bound_ms(collection, "_ts_valid_until", row.get(vu_idx))?;
            let from_ok = from.is_none_or(|bound| vat >= bound);
            let until_ok = until.is_none_or(|bound| vat < bound);
            if !from_ok || !until_ok {
                continue 'row;
            }
        }

        // Build a Value::Object doc for filter evaluation.
        let doc = row_to_object(&col_names, &row);

        for f in &filters {
            if !f.matches_value(&doc, &crs)? {
                continue 'row;
            }
        }

        rows.push(row);
    }

    // Computed columns.
    let mut result_rows: Vec<Vec<Value>> = Vec::with_capacity(rows.len());
    for row in rows {
        let mut out = row;
        let doc = row_to_object(&col_names, &out);
        for cc in &computed_cols {
            out.push(cc.expr.eval(&doc, &crs)?);
        }
        result_rows.push(out);
    }

    // Sort.
    let extended_names: Vec<String> = {
        let mut names = col_names.clone();
        for cc in &computed_cols {
            names.push(cc.alias.clone());
        }
        names
    };

    if !sort_keys.is_empty() {
        result_rows.sort_by(|a, b| {
            for key in &sort_keys {
                // A computed key has no stored column to match against these
                // materialized rows; skip it rather than inventing a name.
                let Some(field) = key.as_column() else {
                    continue;
                };
                let idx = extended_names.iter().position(|n| n == field);
                let va = idx.and_then(|i| a.get(i)).unwrap_or(&Value::Null);
                let vb = idx.and_then(|i| b.get(i)).unwrap_or(&Value::Null);
                // NULL placement follows the key's NULLS FIRST/LAST setting,
                // which the sort direction never flips.
                let ord = match key.order_nulls(va == &Value::Null, vb == &Value::Null) {
                    Some(ord) => ord,
                    None => key.direct(compare_values(va, vb)),
                };
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    // Limit.
    let effective_limit = if limit == 0 { usize::MAX } else { limit };
    result_rows.truncate(effective_limit);

    // Projection.
    let (out_columns, out_rows) = if projection.is_empty() || projection == extended_names {
        (extended_names, result_rows)
    } else {
        let proj_indices: Vec<usize> = projection
            .iter()
            .filter_map(|p| extended_names.iter().position(|n| n == p))
            .collect();
        let out_cols: Vec<String> = proj_indices
            .iter()
            .map(|&i| extended_names[i].clone())
            .collect();
        let out_r: Vec<Vec<Value>> = result_rows
            .into_iter()
            .map(|row| {
                proj_indices
                    .iter()
                    .map(|&i| row.get(i).cloned().unwrap_or(Value::Null))
                    .collect()
            })
            .collect();
        (out_cols, out_r)
    };

    Ok(QueryResult {
        columns: out_columns,
        rows: out_rows,
        rows_affected: 0,
        command: None,
    })
}

/// MaterializeScan: cursor-paginated raw scan for the clone materializer.
///
/// Response is msgpack-encoded `[next_cursor: bin, entries: [[row_bytes: bin], ...]]`.
pub async fn materialize_scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    cursor: &[u8],
    count: usize,
    cut: VersionCut,
) -> Result<QueryResult, LiteError> {
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    let col_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();

    let all_rows: Vec<Vec<Value>> = engine
        .columnar
        .scan_versions(collection, cut)
        .await?
        .into_iter()
        .map(|row| row.values)
        .collect();

    let public = super::super::columnar_projection::public_storage_rows(
        engine.storage.as_ref(),
        collection,
        &schema,
        QueryResult {
            columns: col_names,
            rows: all_rows,
            rows_affected: 0,
            command: None,
        },
    )
    .await?;
    let col_names = public.columns;
    let all_rows = public.rows;

    // Cursor is a msgpack-encoded row index (u64).
    let cursor_offset: u64 = if cursor.is_empty() {
        0
    } else {
        zerompk::from_msgpack(cursor).unwrap_or(0)
    };

    let mut page: Vec<Vec<u8>> = Vec::with_capacity(count);
    let mut last_idx: u64 = cursor_offset;

    for (idx, row) in all_rows.into_iter().enumerate() {
        let row_idx = idx as u64;
        if row_idx < cursor_offset {
            continue;
        }
        if page.len() >= count {
            break;
        }

        let obj = row_to_object(&col_names, &row);
        let bytes = zerompk::to_msgpack_vec(&obj).map_err(|e| LiteError::Serialization {
            detail: format!("materialize_scan serialize row: {e}"),
        })?;
        page.push(bytes);
        last_idx = row_idx + 1;
    }

    let next_cursor: Vec<u8> = if page.len() < count {
        Vec::new()
    } else {
        zerompk::to_msgpack_vec(&last_idx).map_err(|e| LiteError::Serialization {
            detail: format!("materialize_scan encode cursor: {e}"),
        })?
    };

    let payload = encode_materialize_payload(&next_cursor, &page);

    Ok(QueryResult {
        columns: vec!["payload".into()],
        rows: vec![vec![Value::Bytes(payload)]],
        rows_affected: 0,
        command: None,
    })
}

// ── Helpers ──────────────────────────────────────────────────────────────────

fn validity_bound_ms(
    collection: &str,
    column: &str,
    value: Option<&Value>,
) -> Result<Option<i64>, LiteError> {
    match value {
        Some(Value::Integer(bound)) => Ok(Some(*bound)),
        Some(Value::Null) => Ok(None),
        _ => Err(LiteError::Unsupported {
            detail: format!(
                "valid-time reads on columnar collection '{collection}' require integer milliseconds or NULL in '{column}'; received {value:?}"
            ),
        }),
    }
}

pub(super) fn row_to_object(col_names: &[String], row: &[Value]) -> Value {
    let mut map: HashMap<String, Value> = HashMap::with_capacity(col_names.len());
    for (i, name) in col_names.iter().enumerate() {
        map.insert(name.clone(), row.get(i).cloned().unwrap_or(Value::Null));
    }
    Value::Object(map)
}

fn compare_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(Ordering::Equal),
        (Value::Integer(x), Value::Float(y)) => {
            (*x as f64).partial_cmp(y).unwrap_or(Ordering::Equal)
        }
        (Value::Float(x), Value::Integer(y)) => {
            x.partial_cmp(&(*y as f64)).unwrap_or(Ordering::Equal)
        }
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Null, Value::Null) => Ordering::Equal,
        (Value::Null, _) => Ordering::Less,
        (_, Value::Null) => Ordering::Greater,
        _ => Ordering::Equal,
    }
}

fn encode_materialize_payload(next_cursor: &[u8], entries: &[Vec<u8>]) -> Vec<u8> {
    let mut out = Vec::new();
    write_array_header(&mut out, 2);
    write_bin(&mut out, next_cursor);
    write_array_header(&mut out, entries.len());
    for entry in entries {
        write_bin(&mut out, entry);
    }
    out
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "valid_time_tests.rs"]
mod valid_time_tests;
