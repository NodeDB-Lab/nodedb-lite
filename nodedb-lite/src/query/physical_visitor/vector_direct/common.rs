// SPDX-License-Identifier: Apache-2.0
//! Row primitives shared by every vector-primary direct write.
//!
//! A vector-primary row on Lite is three things keyed by one `doc_id`: the
//! durable vector (`engine::vector::durable`), the live HNSW node reached
//! through `vector_id_map`, and the payload row in the CRDT store, which is
//! what `SELECT`, RETURNING, and predicate targeting read.

use crate::engine::vector::VectorIndexKey;
use std::collections::HashMap;
use std::sync::Arc;
#[cfg(test)]
use std::sync::Mutex;

use nodedb_types::Surrogate;
use nodedb_types::value::Value;

#[cfg(test)]
use crate::engine::crdt::CrdtEngine;
use crate::engine::vector::VectorState;
#[cfg(test)]
use crate::engine::vector::nodes::{encode_sidecar, upsert_node};
#[cfg(test)]
use crate::engine::vector::resident::check_insert_widths;
use crate::error::LiteError;
#[cfg(test)]
use crate::nodedb::LockExt;
#[cfg(test)]
use crate::nodedb::convert::loro_value_to_document;
use crate::storage::engine::StorageEngine;

pub(super) use crate::query::on_conflict::apply_patch;

/// A stored vector-primary row: its identity and payload fields.
#[cfg(test)]
pub(super) type StoredRow = (String, HashMap<String, Value>);

/// The sidecar field that records the vector's dimension.
pub(super) use crate::engine::vector::row::EMBEDDING_DIM_FIELD;

/// The HNSW bucket a `(collection, field)` pair writes into.
pub(super) fn index_key(collection: &str, field: &str) -> VectorIndexKey {
    VectorIndexKey::new(collection, field)
}

/// The row identity a direct write carries. Lite binds no surrogate to a
/// primary key, so the key bytes are the identity; an op with no key falls
/// back to the surrogate's text form, which `DeleteBySurrogate` also uses.
pub(super) fn doc_id_for(pk_bytes: &[u8], surrogate: Surrogate) -> Result<String, LiteError> {
    if pk_bytes.is_empty() {
        return Ok(surrogate.to_string());
    }
    String::from_utf8(pk_bytes.to_vec()).map_err(|e| LiteError::BadRequest {
        detail: format!("vector-primary key is not UTF-8: {e}"),
    })
}

/// Decode a payload image into its field map. Empty bytes are an empty row.
pub(super) fn decode_payload(payload: &[u8]) -> Result<HashMap<String, Value>, LiteError> {
    if payload.is_empty() {
        return Ok(HashMap::new());
    }
    zerompk::from_msgpack(payload).map_err(|e| LiteError::Serialization {
        detail: format!("decode vector-primary payload: {e}"),
    })
}

/// Make `embedding` durable for `doc_id`, insert it into the HNSW index,
/// bind the node in the id map, and encode it into the codec sidecar when
/// one is installed. The node `doc_id` held before is tombstoned, so the id
/// keeps one live node. Returns the internal node id.
#[cfg(test)]
pub(super) async fn insert_node<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    index_key: &VectorIndexKey,
    doc_id: &str,
    embedding: &[f32],
    op_name: &str,
) -> Result<u32, LiteError> {
    let _lease = vector_state.prepare_source_lease().await;
    // A vector of another width than the index, loaded back if it was
    // evicted, is refused before its durable row is written.
    check_insert_widths(vector_state, index_key, [embedding.len()]).await?;
    // Durable row first: it is the source of truth both the in-memory index
    // and the pagedb segment are rebuilt from.
    let config =
        crate::engine::vector::durable::config_for_write(vector_state, index_key, embedding.len())
            .await?;
    let ops = [
        config.put_op(index_key)?,
        crate::engine::vector::durable::put_op(index_key, doc_id, embedding)?,
    ];
    vector_state
        .storage
        .batch_write(&ops)
        .await
        .map_err(|e| LiteError::Storage {
            detail: format!("{op_name}: durable vector write failed: {e}"),
        })?;
    config.publish(vector_state, index_key);
    let internal_id = upsert_node(vector_state, index_key, doc_id, embedding).await?;
    encode_sidecar(vector_state, index_key, internal_id, embedding).map_err(|e| {
        LiteError::BadRequest {
            detail: format!("{op_name}: sidecar install failed: {e}"),
        }
    })?;
    Ok(internal_id)
}

/// Commit the source deletion, then tombstone its checked live node.
pub(super) async fn remove_durable<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    index_key: &VectorIndexKey,
    doc_id: &str,
    op_name: &str,
) -> Result<Option<u32>, LiteError> {
    crate::engine::vector::durable::remove_with_config(vector_state, index_key, doc_id)
        .await
        .map_err(|error| LiteError::Storage {
            detail: format!("{op_name}: durable vector remove failed: {error}"),
        })
}

/// Every stored `(doc_id, row)` of `collection`.
#[cfg(test)]
pub(super) fn read_all_rows(crdt: &Mutex<CrdtEngine>, collection: &str) -> Vec<StoredRow> {
    let guard = crdt.lock_or_recover();
    guard
        .list_ids(collection)
        .into_iter()
        .filter_map(|id| {
            let value = guard.read(collection, &id)?;
            let fields = loro_value_to_document(&id, &value)
                .expect("stored row reads as a document")
                .fields;
            Some((id, fields))
        })
        .collect()
}
