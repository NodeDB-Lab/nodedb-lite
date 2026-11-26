// SPDX-License-Identifier: Apache-2.0

//! The columnar candidate of one SQL write, inside or outside a block.
//!
//! Outside a block the statement prepares its own candidate and commits it.
//! Inside a block the block keeps one candidate per collection. The block
//! takes the collection's preparation lease at its first write, and every
//! later statement reuses it. The block's COMMIT publishes the candidate.

use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;
use tokio::sync::OwnedMutexGuard;

use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::source_commit::commit_prepared_columnar;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::block::{BlockState, StagedColumnar};

/// The candidate one columnar statement writes.
pub(crate) enum ColumnarWrite {
    /// The statement's own candidate. It commits when the statement ends.
    Statement(PreparedColumnarMutation),
    /// The block's candidate, held with the block's staged state.
    Block {
        state: OwnedMutexGuard<BlockState>,
        staged: StagedColumnar,
    },
}

impl ColumnarWrite {
    /// The candidate for a write to `collection` under `permit`.
    pub(crate) async fn begin<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
    ) -> Result<Self, LiteError> {
        let Some(block) = engine.txn_blocks.block_for(permit) else {
            return Ok(Self::Statement(
                engine.columnar.prepare_mutation(collection).await?,
            ));
        };
        let mut state = block.state_owned()?;
        state.begin_write(engine, permit).await?;
        let staged = match state.columnar.remove(collection) {
            Some(staged) => staged,
            None => StagedColumnar::new(engine.columnar.prepare_mutation(collection).await?),
        };
        Ok(Self::Block { state, staged })
    }

    /// The candidate the statement changes.
    pub(crate) fn prepared(&mut self) -> &mut PreparedColumnarMutation {
        match self {
            Self::Statement(prepared) => prepared,
            Self::Block { staged, .. } => &mut staged.prepared,
        }
    }

    /// The schema of the candidate's collection.
    pub(crate) fn schema(&self) -> &ColumnarSchema {
        match self {
            Self::Statement(prepared) => prepared.schema(),
            Self::Block { staged, .. } => staged.prepared.schema(),
        }
    }

    /// End the statement that wrote `written` to `collection`.
    ///
    /// A statement's own candidate commits when `changed`. A block's
    /// candidate goes back to the block with `written` recorded.
    pub(crate) async fn finish<S: StorageEngine>(
        self,
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
        written: &[Vec<Value>],
        changed: bool,
    ) -> Result<(), LiteError> {
        match self {
            Self::Statement(prepared) => {
                if changed {
                    commit_prepared_columnar(engine, permit, collection, prepared, written, &[])
                        .await?;
                }
                Ok(())
            }
            Self::Block {
                mut state,
                mut staged,
            } => {
                staged.written.extend_from_slice(written);
                staged.changed |= changed;
                state.columnar.insert(collection.to_owned(), staged);
                Ok(())
            }
        }
    }
}
