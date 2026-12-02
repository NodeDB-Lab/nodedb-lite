// SPDX-License-Identifier: Apache-2.0
use super::super::history_reads::{documents_at, history_cut};
use super::super::is_strict;
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_value;
use crate::query::document_ops::unit::DocumentTarget;
use crate::query::engine::LiteQueryEngine;
#[cfg(test)]
use crate::query::value_utils::value_to_string;
use crate::storage::engine::StorageEngine;
use nodedb_types::SystemTimeScope;
use nodedb_types::value::Value;
use std::collections::HashMap;
/// Collection and column bindings for document joins.
#[derive(Clone, Copy)]
pub(crate) struct DocumentJoin<'a> {
    pub target_collection: &'a str,
    pub source_collection: &'a str,
    pub source_alias: &'a str,
    pub target_join_col: &'a str,
    pub source_join_col: &'a str,
    /// The system time the source rows are read at.
    pub source_time: SystemTimeScope,
    pub target_time: SystemTimeScope,
}

/// Every document of `collection` at `scope`, as `(id, fields)`.
///
/// A current read takes the CRDT or strict store. A read at a cut takes the
/// collection's history, through [`history_cut`]: a collection that is not
/// bitemporal answers `LiteError::Unsupported` for one.
pub(in crate::query) async fn documents_at_scope<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<Vec<(DocumentTarget, HashMap<String, Value>)>, LiteError> {
    let identity_column = if is_strict(engine, collection) {
        None
    } else {
        Some(crate::query::document_rows::identity_column(&*engine.storage, collection).await?)
    };
    match history_cut(engine, collection, scope, None).await? {
        Some(cut) => documents_at(engine, collection, cut)
            .await?
            .into_iter()
            .map(|(id, mut fields)| {
                if let Some(col) = identity_column.as_deref() {
                    fields
                        .entry(col.to_owned())
                        .or_insert_with(|| Value::String(id.clone()));
                }
                let target = selected_target(engine, collection, id, &fields)?;
                Ok((target, fields))
            })
            .collect(),
        None => {
            let current = current_documents(engine, collection, identity_column.as_deref()).await?;
            match crate::query::txn::scope::scoped_block() {
                Some(block) => {
                    with_block_writes(
                        engine,
                        &block,
                        collection,
                        current,
                        identity_column.as_deref(),
                    )
                    .await
                }
                None => Ok(current),
            }
        }
    }
}

/// `current` with the writes of `block` merged over it: a strict
/// collection reads the block's candidate rows, a schemaless one overlays
/// each row the block wrote.
async fn with_block_writes<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &crate::query::txn::block::TxnBlock,
    collection: &str,
    current: Vec<(DocumentTarget, HashMap<String, Value>)>,
    identity_column: Option<&str>,
) -> Result<Vec<(DocumentTarget, HashMap<String, Value>)>, LiteError> {
    if let Some(schema) = engine.strict.schema(collection) {
        let Some(rows) = block
            .strict_rows(engine.storage.as_ref(), collection)
            .await?
        else {
            return Ok(current);
        };
        return rows
            .into_iter()
            .map(|row| {
                let id = DocumentTarget::StrictKey(engine.strict.key_from_row(collection, &row)?);
                let fields = schema
                    .columns
                    .iter()
                    .zip(row)
                    .map(|(column, value)| (column.name.clone(), value))
                    .collect();
                Ok((id, fields))
            })
            .collect();
    }
    let own = block
        .state()?
        .history
        .as_ref()
        .and_then(|history| history.candidate_rows(collection));
    let Some(own) = own else {
        return Ok(current);
    };
    let mut rows: Vec<(DocumentTarget, HashMap<String, Value>)> = current
        .into_iter()
        .filter(|(target, _)| match target {
            DocumentTarget::DocumentId(id) => !own.contains_key(id),
            DocumentTarget::Row | DocumentTarget::StrictKey(_) => true,
        })
        .collect();
    let id_col = identity_column.unwrap_or(crate::query::document_rows::ID_COLUMN);
    for (id, row) in own {
        let Some(row) = row else {
            continue;
        };
        let Value::Object(mut fields) = loro_value_to_value(&row)? else {
            return Err(LiteError::Corrupted {
                detail: format!("staged document '{collection}/{id}' is not an object"),
            });
        };
        fields
            .entry(id_col.to_owned())
            .or_insert_with(|| Value::String(id.clone()));
        rows.push((DocumentTarget::DocumentId(id), fields));
    }
    Ok(rows)
}

/// Read each visible row once, preserving the public document identity projection.
async fn current_documents<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    identity_column: Option<&str>,
) -> Result<Vec<(DocumentTarget, HashMap<String, Value>)>, LiteError> {
    if is_strict(engine, collection) {
        let schema = engine
            .strict
            .schema(collection)
            .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
        return engine
            .strict
            .list_rows(collection)
            .await?
            .into_iter()
            .map(|row| {
                let id = DocumentTarget::StrictKey(engine.strict.key_from_row(collection, &row)?);
                Ok((
                    id,
                    schema
                        .columns
                        .iter()
                        .zip(row)
                        .map(|(column, value)| (column.name.clone(), value))
                        .collect(),
                ))
            })
            .collect();
    }
    let id_col = identity_column.unwrap_or(crate::query::document_rows::ID_COLUMN);
    let crdt = crate::engine::crdt::crdt_view_for_collection(&engine.crdt, collection)?;
    crdt.list_ids(collection)
        .into_iter()
        .map(|id| {
            let row = crdt
                .read_document(collection, &id)
                .ok_or_else(|| LiteError::Corrupted {
                    detail: format!("visible document '{collection}/{id}' has no stored body"),
                })?;
            let Value::Object(mut fields) = loro_value_to_value(&row)? else {
                return Err(LiteError::Corrupted {
                    detail: format!("document '{collection}/{id}' is not an object"),
                });
            };
            fields
                .entry(id_col.to_owned())
                .or_insert_with(|| Value::String(id.clone()));
            Ok((id.into(), fields))
        })
        .collect()
}

fn selected_target<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    id: String,
    fields: &HashMap<String, Value>,
) -> Result<DocumentTarget, LiteError> {
    let Some(schema) = engine.strict.schema(collection) else {
        return Ok(id.into());
    };
    let row = schema
        .columns
        .iter()
        .map(|column| fields.get(&column.name).cloned().unwrap_or(Value::Null))
        .collect::<Vec<_>>();
    Ok(DocumentTarget::StrictKey(
        engine.strict.key_from_row(collection, &row)?,
    ))
}

/// Scan a collection and return all document IDs.
#[cfg(test)]
pub(in crate::query) async fn collect_ids_pub<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Vec<String>, LiteError> {
    collect_ids(engine, collection).await
}

/// Fetch a document as a field map — public for query-layer callers.
#[cfg(test)]
pub(in crate::query) async fn fetch_document_value_pub<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    doc_id: &str,
) -> Result<HashMap<String, Value>, LiteError> {
    fetch_document_value(engine, collection, doc_id).await
}

#[cfg(test)]
pub(super) async fn collect_ids<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Vec<String>, LiteError> {
    if is_strict(engine, collection) {
        let schema = engine
            .strict
            .schema(collection)
            .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
        let pk_idx = schema
            .columns
            .iter()
            .position(|c| c.primary_key)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("strict collection '{collection}' has no primary key"),
            })?;
        let all_rows = engine.strict.list_rows(collection).await?;
        all_rows
            .iter()
            .map(|row| {
                row.get(pk_idx).map(value_to_string).ok_or_else(|| LiteError::Storage {
                    detail: format!("strict collection '{collection}' row omits primary key at column {pk_idx}"),
                })
            })
            .collect()
    } else {
        let crdt = crate::engine::crdt::crdt_view_for_collection(&engine.crdt, collection)?;
        Ok(crdt.list_ids(collection))
    }
}

/// Fetch a document as a field map (String → Value).
#[cfg(test)]
pub(super) async fn fetch_document_value<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    doc_id: &str,
) -> Result<HashMap<String, Value>, LiteError> {
    if is_strict(engine, collection) {
        let schema = engine
            .strict
            .schema(collection)
            .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
        let column = schema
            .columns
            .iter()
            .find(|column| column.primary_key)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("strict collection '{collection}' has no primary key"),
            })?;
        let pk = crate::query::engine_read::parse_pk_value(doc_id, &column.column_type);
        if matches!(pk, Value::Null) || !column.column_type.accepts(&pk) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "identity '{doc_id}' does not match primary key '{}'",
                    column.name
                ),
            });
        }
        match engine.strict.get(collection, &pk).await? {
            Some(row) => {
                let map = schema
                    .columns
                    .iter()
                    .zip(row)
                    .map(|(col, value)| (col.name.clone(), value))
                    .collect();
                Ok(map)
            }
            None => Ok(HashMap::new()),
        }
    } else {
        let id_col =
            crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
        let crdt = crate::engine::crdt::crdt_view_for_collection(&engine.crdt, collection)?;
        match crdt.read_document(collection, doc_id) {
            Some(val) => match loro_value_to_value(&val)? {
                Value::Object(mut map) => {
                    map.entry(id_col)
                        .or_insert_with(|| Value::String(doc_id.to_owned()));
                    Ok(map)
                }
                _ => Err(LiteError::Corrupted {
                    detail: format!("document '{collection}/{doc_id}' is not an object"),
                }),
            },
            None => Ok(HashMap::new()),
        }
    }
}
