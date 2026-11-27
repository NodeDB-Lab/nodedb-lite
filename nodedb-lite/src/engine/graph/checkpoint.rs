// SPDX-License-Identifier: Apache-2.0

//! Whether the stored CSR checkpoints cover every committed edge row.
//!
//! A CSR checkpoint is written only by a flush. Each source batch that
//! persists an `__edges__` row carries the incomplete state, so the state
//! and the rows commit together. A flush writes the incomplete state in its
//! own batch, then the complete state once every CSR checkpoint is stored.
//! An open rebuilds the CSR from the edge rows when the state is not
//! complete. A fenced database never flushes, so it rebuilds on reopen.

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::edge::EDGE_CRDT_PREFIX;

const KEY: &[u8] = b"graph_csr_checkpoint_state";
const FORMAT: u32 = 1;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct CheckpointState {
    format_version: u32,
    complete: bool,
}

fn state_op(complete: bool) -> Result<WriteOp, LiteError> {
    let state = CheckpointState {
        format_version: FORMAT,
        complete,
    };
    let value = zerompk::to_msgpack_vec(&state).map_err(|error| LiteError::Serialization {
        detail: format!("CSR checkpoint state: {error}"),
    })?;
    Ok(WriteOp::Put {
        ns: Namespace::Meta,
        key: KEY.to_vec(),
        value,
    })
}

/// Whether CRDT collection `collection` holds the edge rows of a graph collection.
pub(crate) fn is_edge_collection(collection: &str) -> bool {
    collection.starts_with(EDGE_CRDT_PREFIX)
}

/// The write that marks the stored CSR checkpoints as behind the edge rows.
pub(crate) fn incomplete_op() -> Result<WriteOp, LiteError> {
    state_op(false)
}

/// Mark the stored CSR checkpoints as covering every committed edge row.
///
/// Call it only after every CSR checkpoint of the flush is stored, and only
/// while no source commit is fenced.
pub(crate) async fn persist_complete<S: StorageEngine>(storage: &S) -> Result<(), LiteError> {
    storage.batch_write(&[state_op(true)?]).await
}

/// Whether the stored CSR checkpoints cover every committed edge row.
///
/// An absent or unreadable state is not complete, so the open rebuilds.
pub(crate) async fn is_complete<S: StorageEngine>(storage: &S) -> Result<bool, LiteError> {
    let Some(bytes) = storage.get(Namespace::Meta, KEY).await? else {
        return Ok(false);
    };
    match zerompk::from_msgpack::<CheckpointState>(&bytes) {
        Ok(state) => Ok(state.format_version == FORMAT && state.complete),
        Err(error) => {
            tracing::warn!(%error, "CSR checkpoint state is unreadable; rebuilding the CSR from edge rows");
            Ok(false)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    #[tokio::test]
    async fn only_a_stored_complete_state_is_complete() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        assert!(!is_complete(&storage).await.unwrap());
        persist_complete(&storage).await.unwrap();
        assert!(is_complete(&storage).await.unwrap());
        storage
            .batch_write(&[incomplete_op().unwrap()])
            .await
            .unwrap();
        assert!(!is_complete(&storage).await.unwrap());
        storage.put(Namespace::Meta, KEY, b"\xc1").await.unwrap();
        assert!(!is_complete(&storage).await.unwrap());
    }
}
