// SPDX-License-Identifier: Apache-2.0

//! Canonical sparse checkpoints with exact collection and field ownership.

use std::collections::{HashMap, HashSet};

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;

use super::index::SparseInvertedIndex;
use super::key::{
    MARKER_KEY, PREFIX, PREFIX_END, SparseIndexKey, StoredKey, collection_documents_prefix,
    decode_key, invalid_checkpoint,
};

/// A single document's sparse vector as persisted.
pub(super) type SerDocument = (String, Vec<(u32, f32)>);
/// Decoded indexes, retained between startup checks and manager construction.
pub(crate) type SparseCheckpoint = HashMap<SparseIndexKey, SparseInvertedIndex>;

/// A complete captured checkpoint, distinct from partial source writes.
pub(crate) struct SerializedSparseCheckpoint {
    writes: Vec<WriteOp>,
    blob_keys: HashSet<Vec<u8>>,
    /// Writes of the same batch after the checkpoint writes.
    trailer: Vec<WriteOp>,
}

impl SerializedSparseCheckpoint {
    /// Commit `writes` in the checkpoint's batch, after its own writes.
    pub(crate) fn with_trailer(mut self, writes: Vec<WriteOp>) -> Self {
        self.trailer.extend(writes);
        self
    }
}

/// Capture a complete replacement while the manager lock is held.
pub(crate) fn serialize_sparse(
    indices: &SparseCheckpoint,
) -> NodeDbResult<SerializedSparseCheckpoint> {
    let mut writes = Vec::with_capacity(indices.len().saturating_add(1));
    let mut blob_keys = HashSet::with_capacity(indices.len());
    writes.push(serialize_checkpoint_marker());
    let mut sorted: Vec<_> = indices.iter().collect();
    sorted.sort_by_key(|(key, _)| *key);
    for (key, index) in sorted {
        let op = serialize_index_documents(key, &index.documents())?;
        if let WriteOp::Put { key, .. } = &op {
            blob_keys.insert(key.clone());
        }
        writes.push(op);
    }
    Ok(SerializedSparseCheckpoint {
        writes,
        blob_keys,
        trailer: Vec::new(),
    })
}

pub(super) fn serialize_checkpoint_marker() -> WriteOp {
    WriteOp::Put {
        ns: Namespace::Vector,
        key: MARKER_KEY.to_vec(),
        value: Vec::new(),
    }
}

pub(super) fn serialize_index_documents(
    index_key: &SparseIndexKey,
    documents: &[SerDocument],
) -> NodeDbResult<WriteOp> {
    let value = zerompk::to_msgpack_vec(&documents)
        .map_err(|error| NodeDbError::serialization("msgpack", error))?;
    Ok(WriteOp::Put {
        ns: Namespace::Vector,
        key: index_key.documents_key()?,
        value,
    })
}

/// The writes that remove the checkpoint blob of every index of `collection`.
pub(crate) async fn collection_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<WriteOp>, LiteError> {
    let prefix = collection_documents_prefix(collection).map_err(|error| LiteError::Storage {
        detail: error.to_string(),
    })?;
    deletes_under(storage, Namespace::Vector, &prefix).await
}

/// Atomically replace captured indexes and retire every absent persisted blob.
///
/// The caller retains source admission through capture and storage publication.
pub(crate) async fn write_serialized_sparse<S: StorageEngine>(
    storage: &S,
    mut checkpoint: SerializedSparseCheckpoint,
) -> NodeDbResult<()> {
    let mut start = PREFIX.to_vec();
    let mut marker = false;
    let mut first_blob = None;
    loop {
        let keys = key_page(storage, &start).await?;
        if keys.is_empty() {
            break;
        }
        for key in &keys {
            match decode_key(key)? {
                StoredKey::Marker => {
                    check_marker(storage, key).await?;
                    marker = true;
                }
                StoredKey::Index(_) => {
                    first_blob.get_or_insert_with(|| key.clone());
                    if !checkpoint.blob_keys.contains(key) {
                        checkpoint.writes.push(WriteOp::Delete {
                            ns: Namespace::Vector,
                            key: key.clone(),
                        });
                    }
                }
            }
        }
        advance(&mut start, keys);
    }
    check_completion(marker, first_blob.as_deref())?;
    checkpoint.writes.extend(checkpoint.trailer);
    storage
        .batch_write(&checkpoint.writes)
        .await
        .map_err(NodeDbError::from)
}

/// Read and check the complete reserved sparse namespace without modifying storage.
///
/// No records means no checkpoint. A completed empty checkpoint remains present.
pub(crate) async fn restore_sparse<S: StorageEngine>(
    storage: &S,
) -> NodeDbResult<Option<SparseCheckpoint>> {
    let mut indices = HashMap::new();
    let mut start = PREFIX.to_vec();
    let mut marker = false;
    let mut first_blob = None;
    loop {
        let keys = key_page(storage, &start).await?;
        if keys.is_empty() {
            break;
        }
        for key in &keys {
            match decode_key(key)? {
                StoredKey::Marker => {
                    check_marker(storage, key).await?;
                    marker = true;
                }
                StoredKey::Index(identity) => {
                    first_blob.get_or_insert_with(|| key.clone());
                    let bytes = storage.get(Namespace::Vector, key).await?.ok_or_else(|| {
                        invalid_checkpoint(key, "index blob disappeared during restore")
                    })?;
                    let index = super::checkpoint_payload::decode_documents(key, &bytes)?;
                    indices.insert(identity, index);
                }
            }
        }
        advance(&mut start, keys);
    }
    check_completion(marker, first_blob.as_deref())?;
    Ok(marker.then_some(indices))
}

async fn key_page<S: StorageEngine>(storage: &S, start: &[u8]) -> NodeDbResult<Vec<Vec<u8>>> {
    storage
        .scan_keys_range(Namespace::Vector, Some(start), Some(PREFIX_END), 128)
        .await
        .map_err(NodeDbError::from)
}

fn advance(start: &mut Vec<u8>, keys: Vec<Vec<u8>>) {
    if let Some(mut last) = keys.into_iter().last() {
        last.push(0);
        *start = last;
    }
}

async fn check_marker<S: StorageEngine>(storage: &S, key: &[u8]) -> NodeDbResult<()> {
    match storage.get(Namespace::Vector, key).await? {
        Some(value) if value.is_empty() => Ok(()),
        _ => Err(invalid_checkpoint(
            key,
            "completed-checkpoint marker must contain an empty value",
        )),
    }
}

fn check_completion(marker: bool, first_blob: Option<&[u8]>) -> NodeDbResult<()> {
    if !marker && let Some(key) = first_blob {
        return Err(invalid_checkpoint(
            key,
            "index blob has no completed-checkpoint marker",
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "checkpoint_corruption_tests.rs"]
mod corruption_tests;
#[cfg(test)]
#[path = "checkpoint_tests.rs"]
mod tests;
