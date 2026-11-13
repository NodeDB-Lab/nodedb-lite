// SPDX-License-Identifier: Apache-2.0
//! Read operations for the Document engine physical visitor.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_value;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::is_strict;

/// PointGet: fetch a single document by ID.
pub async fn point_get<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
) -> Result<QueryResult, LiteError> {
    if let Some(result) =
        super::reads_vector_primary::read(engine, collection, Some(document_id)).await?
    {
        return Ok(result);
    }
    if is_strict(engine, collection) {
        let columns = strict_columns(engine, collection);
        let schema = engine
            .strict
            .schema(collection)
            .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
        let keys: Vec<_> = schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .collect();
        let [column] = keys.as_slice() else {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "strict collection '{collection}' requires a complete typed primary key; use the native Value::Array key API"
                ),
            });
        };
        let pk = crate::query::engine_read::parse_pk_value(document_id, &column.column_type);
        match engine.strict.get(collection, &pk).await? {
            Some(values) => Ok(QueryResult {
                columns,
                rows: vec![values],
                rows_affected: 0,
                command: None,
            }),
            None => Ok(QueryResult::empty()),
        }
    } else {
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        match crdt.read_document(collection, document_id) {
            Some(val) => {
                let bytes = crdt_value_to_msgpack(&val)?;
                drop(crdt);
                Ok(QueryResult {
                    columns: vec!["id".into(), "data".into()],
                    rows: vec![vec![
                        Value::String(document_id.to_string()),
                        Value::Bytes(bytes),
                    ]],
                    rows_affected: 0,
                    command: None,
                })
            }
            None => Ok(QueryResult::empty()),
        }
    }
}

/// Scan: full collection scan with limit/offset.
pub async fn scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    limit: usize,
    offset: usize,
) -> Result<QueryResult, LiteError> {
    if let Some(mut result) = super::reads_vector_primary::read(engine, collection, None).await? {
        result.rows = result.rows.into_iter().skip(offset).take(limit).collect();
        return Ok(result);
    }
    if is_strict(engine, collection) {
        let columns = strict_columns(engine, collection);
        let all_rows = engine.strict.list_rows(collection).await?;
        let rows: Vec<Vec<Value>> = all_rows.into_iter().skip(offset).take(limit).collect();
        Ok(QueryResult {
            columns,
            rows,
            rows_affected: 0,
            command: None,
        })
    } else {
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        let ids = crdt.list_ids(collection);
        let mut rows = Vec::with_capacity(ids.len().min(limit));
        for id in ids.iter().skip(offset).take(limit) {
            if let Some(val) = crdt.read_document(collection, id) {
                let bytes = crdt_value_to_msgpack(&val)?;
                rows.push(vec![Value::String(id.clone()), Value::Bytes(bytes)]);
            }
        }
        drop(crdt);
        Ok(QueryResult {
            columns: vec!["id".into(), "data".into()],
            rows,
            rows_affected: 0,
            command: None,
        })
    }
}

/// RangeScan: current rows whose named field lies in `[lower, upper)`.
/// Bounds use the native protocol's lexical scalar bytes. Sorting precedes LIMIT.
pub async fn range_scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    field: &str,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
    limit: usize,
) -> Result<QueryResult, LiteError> {
    if let Some(mut result) = super::reads_vector_primary::read(engine, collection, None).await? {
        let mut candidates = result
            .rows
            .into_iter()
            .filter_map(|values| {
                let row = Value::Object(
                    result
                        .columns
                        .iter()
                        .cloned()
                        .zip(values.iter().cloned())
                        .collect(),
                );
                range_value(&row, field, lower, upper).map(|value| (value, values))
            })
            .collect::<Vec<_>>();
        candidates
            .sort_by(|left, right| nodedb_query::value_ops::compare_values(&left.0, &right.0));
        result.rows = candidates
            .into_iter()
            .take(limit)
            .map(|(_, row)| row)
            .collect();
        return Ok(result);
    }
    let mut candidates = Vec::new();
    let columns = if let Some(schema) = engine.strict.schema(collection) {
        let columns: Vec<_> = schema
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect();
        for values in engine.strict.list_rows(collection).await? {
            let row = Value::Object(
                columns
                    .iter()
                    .cloned()
                    .zip(values.iter().cloned())
                    .collect(),
            );
            if let Some(value) = range_value(&row, field, lower, upper) {
                candidates.push((value, values));
            }
        }
        columns
    } else {
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        for id in crdt.list_ids(collection) {
            let Some(document) = crdt.read_document(collection, &id) else {
                continue;
            };
            let row = loro_value_to_value(&document)?;
            if let Some(value) = range_value(&row, field, lower, upper) {
                candidates.push((
                    value,
                    vec![
                        Value::String(id),
                        Value::Bytes(crdt_value_to_msgpack(&document)?),
                    ],
                ));
            }
        }
        vec!["id".into(), "data".into()]
    };
    candidates.sort_by(|left, right| nodedb_query::value_ops::compare_values(&left.0, &right.0));
    Ok(QueryResult {
        columns,
        rows: candidates
            .into_iter()
            .take(limit)
            .map(|(_, row)| row)
            .collect(),
        rows_affected: 0,
        command: None,
    })
}

fn range_value(
    row: &Value,
    field: &str,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Option<Value> {
    let value = crate::index::document::field_at(row, field)?;
    let json = serde_json::Value::from(value.clone());
    let text = match json {
        serde_json::Value::String(value) => value,
        serde_json::Value::Number(value) => value.to_string(),
        serde_json::Value::Bool(value) => value.to_string(),
        _ => return None,
    };
    let bytes = text.as_bytes();
    if lower.is_some_and(|bound| bytes < bound) || upper.is_some_and(|bound| bytes >= bound) {
        return None;
    }
    Some(value.clone())
}

/// EstimateCount: exact document count for the collection.
pub async fn estimate_count<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    let count: u64 = if is_strict(engine, collection) {
        engine.strict.count(collection).await? as u64
    } else {
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        crdt.list_ids(collection).len() as u64
    };
    Ok(QueryResult {
        columns: vec!["count".into()],
        rows: vec![vec![Value::Integer(count as i64)]],
        rows_affected: 0,
        command: None,
    })
}

// ─── Internal helpers ────────────────────────────────────────────────────────

fn strict_columns<S: StorageEngine>(engine: &LiteQueryEngine<S>, collection: &str) -> Vec<String> {
    engine
        .strict
        .schema(collection)
        .map(|s| s.columns.iter().map(|c| c.name.clone()).collect())
        .unwrap_or_default()
}

fn crdt_value_to_msgpack(val: &loro::LoroValue) -> Result<Vec<u8>, LiteError> {
    let ndb_val = loro_value_to_value(val)?;
    let Value::Object(fields) = ndb_val else {
        return Err(LiteError::Serialization {
            detail: "materialized document must contain an object".into(),
        });
    };
    crate::nodedb::convert::encode_document_fields(&fields)
}
