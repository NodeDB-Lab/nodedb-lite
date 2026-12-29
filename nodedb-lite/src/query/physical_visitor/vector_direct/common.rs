// SPDX-License-Identifier: Apache-2.0
//! Row primitives shared by every vector-primary direct write.
//!
//! A vector-primary row on Lite is three things keyed by one `doc_id`: the
//! durable vector (`engine::vector::durable`), the live HNSW node reached
//! through `vector_id_map`, and the payload row in the CRDT store, which is
//! what `SELECT`, RETURNING, and predicate targeting read.

#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
use std::collections::HashMap;
#[cfg(test)]
use std::sync::Mutex;

use nodedb_types::Surrogate;
use nodedb_types::value::Value;

#[cfg(test)]
use crate::engine::crdt::CrdtEngine;
use crate::error::LiteError;
#[cfg(test)]
use crate::nodedb::LockExt;
#[cfg(test)]
use crate::nodedb::convert::loro_value_to_document;

pub(super) use crate::query::on_conflict::apply_patch;

/// A stored vector-primary row: its identity and payload fields.
#[cfg(test)]
pub(super) type StoredRow = (String, HashMap<String, Value>);

/// The sidecar field that records the vector's dimension.
#[cfg(feature = "vector")]
pub(super) use crate::engine::vector::row::EMBEDDING_DIM_FIELD;
#[cfg(not(feature = "vector"))]
pub(super) const EMBEDDING_DIM_FIELD: &str = "_embedding_dim";

/// The HNSW bucket a `(collection, field)` pair writes into.
#[cfg(feature = "vector")]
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
