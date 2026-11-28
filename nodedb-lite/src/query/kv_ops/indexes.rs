// SPDX-License-Identifier: Apache-2.0
//! Secondary and sorted indexes on typed KV rows.
//!
//! The indexes live in the shared catalog (`crate::index`) as key-value
//! indexes. Prepared KV source commits add the
//! secondary and sorted entries the written rows imply to the same storage
//! batch. Truncate and collection drop clear rows and entries in one batch
//! the same way. A secondary entry names
//! a row by the hex of its key, which reads back whatever bytes the key is.
//! A raw (untyped) body has no columns to index; an expired row holds no
//! entries a read or a unique check counts.

use nodedb_types::Namespace;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::index::durable::RowImage;
use crate::index::key::{doc_id_of_key, key_of_doc_id};
use crate::index::{IndexCatalog, IndexEngine};
use crate::query::document_ops::indexes::{CreateIndexRequest, declare_index, drop_field_index};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::body::decode_kv_map;
use super::reads::{decode_value, is_expired, kv_key, split_kv_key};

/// The row a stored KV value holds for its indexes: its typed columns, none
/// for a raw body, and no row at all once expired.
fn stored_row(stored: &[u8]) -> Result<Option<Value>, LiteError> {
    let Some((deadline, body)) = decode_value(stored) else {
        return Ok(None);
    };
    if is_expired(deadline) {
        return Ok(None);
    }
    Ok(Some(Value::Object(
        decode_kv_map(body)?.unwrap_or_default(),
    )))
}

/// Every live row of `collection` with the document id its entries carry.
pub(crate) async fn kv_index_rows<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<(String, Value)>, LiteError> {
    let mut prefix = collection.as_bytes().to_vec();
    prefix.push(0);
    let mut rows = Vec::new();
    for (composite, stored) in storage.scan_prefix(Namespace::Kv, &prefix).await? {
        let Some((coll, key)) = split_kv_key(&composite) else {
            continue;
        };
        if coll != collection {
            continue;
        }
        if let Some(row) = stored_row(&stored)? {
            rows.push((doc_id_of_key(key), row));
        }
    }
    Ok(rows)
}

/// The stored row an index entry of `collection` names.
pub(crate) async fn kv_row_by_doc_id<S: StorageEngine>(
    storage: &S,
    collection: &str,
    doc_id: &str,
) -> Result<Option<Value>, LiteError> {
    let Some(key) = key_of_doc_id(doc_id) else {
        return Ok(None);
    };
    match storage
        .get(Namespace::Kv, &kv_key(collection, &key))
        .await?
    {
        Some(stored) => stored_row(&stored),
        None => Ok(None),
    }
}

/// The rows KV writes `ops` leave behind, as index row images.
pub(crate) fn kv_images(
    ops: &[WriteOp],
    indexes: &IndexCatalog,
) -> Result<Vec<RowImage>, LiteError> {
    let mut images = Vec::new();
    for op in ops {
        let key = match op {
            WriteOp::Put {
                ns: Namespace::Kv,
                key,
                ..
            }
            | WriteOp::Delete {
                ns: Namespace::Kv,
                key,
            } => key,
            _ => continue,
        };
        let Some((collection, user_key)) = split_kv_key(key) else {
            continue;
        };
        if !indexes.has_defs(collection, IndexEngine::KeyValue) {
            continue;
        }
        let row = match op {
            WriteOp::Put { value, .. } => stored_row(value)?,
            WriteOp::Delete { .. } => None,
        };
        images.push(RowImage {
            collection: collection.to_string(),
            doc_id: doc_id_of_key(user_key),
            row,
        });
    }
    Ok(images)
}

/// Delete every KV row `collection` holds and drop every index on it,
/// secondary and sorted, definitions and entries, in one storage batch:
/// what dropping the collection does to its key-value state.
///
/// The public KV API's buffered writes and cached values of the collection
/// are forgotten first, under the write-order lock, so no pending put
/// resurrects a row after the drop.
///
/// A sync purge calls it, and wasm32 builds have no sync client.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) async fn kv_drop_collection<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<(), LiteError> {
    let _order = super::source::order(&engine.kv_local, &engine.fts_state.commits).await?;
    engine.kv_local.forget_collection(collection);
    let storage = &*engine.storage;
    engine
        .indexes
        .drop_collection_with(
            storage,
            &engine.fts_state.commits,
            collection,
            || kv_row_deletes(storage, collection),
            (),
            None,
        )
        .await
}

/// A delete of every row `collection` holds in storage.
pub(crate) async fn kv_row_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<WriteOp>, LiteError> {
    let mut ops = Vec::new();
    for (composite, _) in storage
        .scan_prefix(Namespace::Kv, &kv_key(collection, b""))
        .await?
    {
        if split_kv_key(&composite).is_some_and(|(coll, _)| coll == collection) {
            ops.push(WriteOp::Delete {
                ns: Namespace::Kv,
                key: composite,
            });
        }
    }
    Ok(ops)
}

/// RegisterIndex: declare a key-value index on `field` of `collection` and
/// build it from the rows the collection holds. The index is built whether
/// or not `backfill` asks: an index missing existing rows would answer
/// lookups without them.
pub async fn kv_register_index<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    field: &str,
    _backfill: bool,
) -> Result<QueryResult, LiteError> {
    let _order = super::source::order(&engine.kv_local, &engine.fts_state.commits).await?;
    declare_index(
        engine,
        CreateIndexRequest {
            name: None,
            collection,
            field,
            unique: false,
            case_insensitive: false,
            predicate: None,
            if_not_exists: true,
        },
        IndexEngine::KeyValue,
    )
    .await
}

/// DropIndex: remove the key-value index on `field` of `collection`.
pub async fn kv_drop_index<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    field: &str,
) -> Result<QueryResult, LiteError> {
    let _order = super::source::order(&engine.kv_local, &engine.fts_state.commits).await?;
    drop_field_index(engine, collection, field).await
}
