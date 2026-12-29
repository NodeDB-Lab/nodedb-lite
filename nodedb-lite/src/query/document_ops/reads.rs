// SPDX-License-Identifier: Apache-2.0
//! Read operations for the Document engine physical visitor.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::crdt::crdt_view_for_collection;
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_value;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::block::TxnBlock;
use crate::storage::engine::StorageEngine;

use super::is_strict;

/// PointGet: fetch a single document by ID.
pub async fn point_get<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
) -> Result<QueryResult, LiteError> {
    #[cfg(feature = "vector")]
    if let Some(result) =
        super::reads_vector_primary::read(engine, collection, Some(document_id)).await?
    {
        return Ok(result);
    }
    // Inside a block that wrote the collection, its candidate row answers.
    if let Some(scoped) = super::reads_block::scoped_rows(engine, collection).await? {
        return Ok(super::reads_block::point_of(
            engine,
            collection,
            scoped,
            document_id,
        ));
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
        let identity_col =
            crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
        let crdt = crdt_view_for_collection(&engine.crdt, collection)?;
        match crdt.read_document(collection, document_id) {
            Some(val) => {
                let bytes = crdt_value_to_msgpack(&val)?;
                Ok(QueryResult {
                    columns: crate::query::document_rows::data_columns_for(&identity_col),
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
    #[cfg(feature = "vector")]
    if let Some(mut result) = super::reads_vector_primary::read(engine, collection, None).await? {
        result.rows = result.rows.into_iter().skip(offset).take(limit).collect();
        return Ok(result);
    }
    // Inside a block that wrote the collection, its candidate rows answer.
    if let Some(mut result) = super::reads_block::scoped_rows(engine, collection).await? {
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
        let identity_col =
            crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
        let crdt = crdt_view_for_collection(&engine.crdt, collection)?;
        let ids = crdt.list_ids(collection);
        let mut rows = Vec::with_capacity(ids.len().min(limit));
        for id in ids.iter().skip(offset).take(limit) {
            if let Some(val) = crdt.read_document(collection, id) {
                let bytes = crdt_value_to_msgpack(&val)?;
                rows.push(vec![Value::String(id.clone()), Value::Bytes(bytes)]);
            }
        }
        Ok(QueryResult {
            columns: crate::query::document_rows::data_columns_for(&identity_col),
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
    #[cfg(feature = "vector")]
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
    // Inside a block that wrote the collection, its candidate rows answer.
    if let Some(scoped) = super::reads_block::scoped_rows(engine, collection).await? {
        let candidates = if engine.strict.schema(collection).is_some() {
            scoped
                .rows
                .into_iter()
                .filter_map(|values| {
                    let row = Value::Object(
                        scoped
                            .columns
                            .iter()
                            .cloned()
                            .zip(values.iter().cloned())
                            .collect(),
                    );
                    range_value(&row, field, lower, upper).map(|value| (value, values))
                })
                .collect()
        } else {
            let mut candidates = Vec::with_capacity(scoped.rows.len());
            for values in scoped.rows {
                let Some(Value::Bytes(body)) = values.get(1) else {
                    continue;
                };
                let row = nodedb_types::decode_object(body).map_err(|error| {
                    LiteError::Serialization {
                        detail: format!("a staged row of '{collection}' does not decode: {error}"),
                    }
                })?;
                if let Some(value) = range_value(&row, field, lower, upper) {
                    candidates.push((value, values));
                }
            }
            candidates
        };
        return Ok(ranged(scoped.columns, candidates, limit));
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
        let identity_col =
            crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
        let documents =
            crdt_view_for_collection(&engine.crdt, collection)?.scan_documents(collection);
        candidates = document_range(documents, field, lower, upper)?;
        crate::query::document_rows::data_columns_for(&identity_col)
    };
    Ok(ranged(columns, candidates, limit))
}

/// One range read: the rows of `collection` whose `field` lies in `[lower, upper)`.
pub(crate) struct RangeRequest<'r> {
    pub(crate) collection: &'r str,
    pub(crate) field: &'r str,
    pub(crate) lower: Option<&'r [u8]>,
    pub(crate) upper: Option<&'r [u8]>,
    pub(crate) limit: usize,
}

/// [`range_scan`] inside transaction block `block`.
///
/// A collection the block wrote ranges over the block's own writes merged
/// over its published rows. Any other collection ranges over published rows.
pub(crate) async fn range_scan_in_block<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &TxnBlock,
    request: RangeRequest<'_>,
) -> Result<QueryResult, LiteError> {
    let RangeRequest {
        collection,
        field,
        lower,
        upper,
        limit,
    } = request;
    let Some(own_writes) = block.candidate_rows(collection)? else {
        return range_scan(engine, collection, field, lower, upper, limit).await;
    };
    let identity_col =
        crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
    let published = crdt_view_for_collection(&engine.crdt, collection)?.scan_documents(collection);
    let candidates = document_range(own_writes.overlay_documents(published), field, lower, upper)?;
    Ok(ranged(
        crate::query::document_rows::data_columns_for(&identity_col),
        candidates,
        limit,
    ))
}

/// The documents of `documents` whose `field` lies in `[lower, upper)`, each
/// with its range value and its native row.
fn document_range(
    documents: Vec<(String, loro::LoroValue)>,
    field: &str,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Result<Vec<(Value, Vec<Value>)>, LiteError> {
    let mut candidates = Vec::new();
    for (id, document) in documents {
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
    Ok(candidates)
}

/// The first `limit` of `candidates` in range-value order.
fn ranged(
    columns: Vec<String>,
    mut candidates: Vec<(Value, Vec<Value>)>,
    limit: usize,
) -> QueryResult {
    candidates.sort_by(|left, right| nodedb_query::value_ops::compare_values(&left.0, &right.0));
    QueryResult {
        columns,
        rows: candidates
            .into_iter()
            .take(limit)
            .map(|(_, row)| row)
            .collect(),
        rows_affected: 0,
        command: None,
    }
}

fn range_value(
    row: &Value,
    field: &str,
    lower: Option<&[u8]>,
    upper: Option<&[u8]>,
) -> Option<Value> {
    let value = crate::index::document::field_at(row, field)?;
    let text = match value {
        // A decimal reads as its normalized text, the key Origin files a
        // stored decimal under, so `1.5` and `1.50` fall in one range.
        Value::Decimal(d) => d.normalize().to_string(),
        other => match serde_json::Value::from(other.clone()) {
            serde_json::Value::String(value) => value,
            serde_json::Value::Number(value) => value.to_string(),
            serde_json::Value::Bool(value) => value.to_string(),
            _ => return None,
        },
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
    // Inside a block that wrote the collection, its candidate rows count.
    let scoped = super::reads_block::scoped_rows(engine, collection).await?;
    let count: u64 = if let Some(scoped) = scoped {
        scoped.rows.len() as u64
    } else if is_strict(engine, collection) {
        engine.strict.count(collection).await? as u64
    } else {
        crdt_view_for_collection(&engine.crdt, collection)?
            .list_ids(collection)
            .len() as u64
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

pub(super) fn crdt_value_to_msgpack(val: &loro::LoroValue) -> Result<Vec<u8>, LiteError> {
    let ndb_val = loro_value_to_value(val)?;
    let Value::Object(mut fields) = ndb_val else {
        return Err(LiteError::Serialization {
            detail: "materialized document must contain an object".into(),
        });
    };
    fields.remove(crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD);
    crate::nodedb::convert::encode_document_fields(&fields)
}
