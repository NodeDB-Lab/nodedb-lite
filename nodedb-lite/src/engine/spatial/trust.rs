// SPDX-License-Identifier: Apache-2.0

//! Whether the flushed spatial checkpoint covers every committed source row.
//!
//! Only a flush writes the R-tree checkpoint. Each source batch that writes
//! a spatial source row carries the incomplete state, so the state and the
//! rows commit together. A flush writes the complete state once its
//! checkpoint is stored. An open rebuilds every R-tree from the source rows
//! when the state is not complete. A fenced database never flushes, so it
//! rebuilds on reopen.

use crate::engine::complete_state::CompleteState;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

const KEY: &[u8] = b"spatial_checkpoint_state";
const STATE: CompleteState = CompleteState::new(KEY, "spatial");

/// The write that marks the stored spatial checkpoint as behind the source rows.
pub(crate) fn incomplete_op() -> Result<WriteOp, LiteError> {
    STATE.incomplete_op()
}

/// Mark the stored spatial checkpoint as covering every committed source row.
///
/// Call it only after the flush stores the checkpoint, and only while no
/// source commit is fenced.
pub(crate) async fn persist_complete<S: StorageEngine>(storage: &S) -> Result<(), LiteError> {
    STATE.persist_complete(storage).await
}

/// Whether the stored spatial checkpoint covers every committed source row.
///
/// An absent or unreadable state is not complete, so the open rebuilds.
pub(crate) async fn is_complete<S: StorageEngine>(storage: &S) -> Result<bool, LiteError> {
    STATE.is_complete(storage).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use nodedb_types::Namespace;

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
