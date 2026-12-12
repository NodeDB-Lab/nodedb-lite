// SPDX-License-Identifier: Apache-2.0

//! Durable complete/incomplete flag for an index checkpoint.
//!
//! A source batch writes the incomplete state together with its rows. A
//! flush writes the complete state once the checkpoint is stored. An open
//! rebuilds the index from the source rows when the state is not complete.

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

const FORMAT: u32 = 1;

#[derive(zerompk::ToMessagePack, zerompk::FromMessagePack)]
struct CheckpointState {
    format_version: u32,
    complete: bool,
}

/// A checkpoint state stored under one meta key.
pub(crate) struct CompleteState {
    key: &'static [u8],
    label: &'static str,
}

impl CompleteState {
    /// `label` names the index in error and log text.
    pub(crate) const fn new(key: &'static [u8], label: &'static str) -> Self {
        Self { key, label }
    }

    fn op(&self, complete: bool) -> Result<WriteOp, LiteError> {
        let state = CheckpointState {
            format_version: FORMAT,
            complete,
        };
        let value = zerompk::to_msgpack_vec(&state).map_err(|error| LiteError::Serialization {
            detail: format!("{} checkpoint state: {error}", self.label),
        })?;
        Ok(WriteOp::Put {
            ns: Namespace::Meta,
            key: self.key.to_vec(),
            value,
        })
    }

    /// The write that marks the stored checkpoint as behind the source rows.
    pub(crate) fn incomplete_op(&self) -> Result<WriteOp, LiteError> {
        self.op(false)
    }

    /// The write that marks the stored checkpoint as covering every
    /// committed source row, for the batch that stores the checkpoint.
    pub(crate) fn complete_op(&self) -> Result<WriteOp, LiteError> {
        self.op(true)
    }

    /// Mark the stored checkpoint as covering every committed source row.
    pub(crate) async fn persist_complete<S: StorageEngine>(
        &self,
        storage: &S,
    ) -> Result<(), LiteError> {
        if self.is_complete(storage).await? {
            return Ok(());
        }
        storage.batch_write(&[self.complete_op()?]).await
    }

    /// Whether the stored checkpoint covers every committed source row.
    ///
    /// An absent or unreadable state is not complete, so the open rebuilds.
    pub(crate) async fn is_complete<S: StorageEngine>(
        &self,
        storage: &S,
    ) -> Result<bool, LiteError> {
        let Some(bytes) = storage.get(Namespace::Meta, self.key).await? else {
            return Ok(false);
        };
        match zerompk::from_msgpack::<CheckpointState>(&bytes) {
            Ok(state) => Ok(state.format_version == FORMAT && state.complete),
            Err(error) => {
                tracing::warn!(%error, index = self.label, "checkpoint state is unreadable; rebuilding from source rows");
                Ok(false)
            }
        }
    }
}
