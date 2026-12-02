// SPDX-License-Identifier: Apache-2.0

//! Whether the stored sparse checkpoint covers every committed source row.
//!
//! A batch with a public sparse source row carries the incomplete state, so
//! the state and the row commit together. A flush stores the checkpoint,
//! removes every source row and writes the complete state in one batch. An
//! open applies the source rows over the checkpoint when the state is not
//! complete. A fenced database never flushes, so it applies them on reopen.

use crate::engine::complete_state::CompleteState;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

const KEY: &[u8] = b"sparse_checkpoint_state";
const STATE: CompleteState = CompleteState::new(KEY, "sparse");

/// The write that marks the stored sparse checkpoint as behind the source rows.
pub(crate) fn incomplete_op() -> Result<WriteOp, LiteError> {
    STATE.incomplete_op()
}

/// The write that marks the stored sparse checkpoint as covering every
/// committed source row.
///
/// Only the batch that stores the checkpoint and removes every source row
/// carries it, and only while no source commit is fenced.
pub(crate) fn complete_op() -> Result<WriteOp, LiteError> {
    STATE.complete_op()
}

/// Whether the stored sparse checkpoint covers every committed source row.
///
/// An absent or unreadable state is not complete, so the open applies the
/// source rows.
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
        storage
            .batch_write(&[complete_op().unwrap()])
            .await
            .unwrap();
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
