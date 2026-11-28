// SPDX-License-Identifier: Apache-2.0

//! The columnar candidate of one SQL write, inside or outside a block.
//!
//! Outside a block the statement prepares its own candidate and commits it.
//! Inside a block the block keeps one candidate per collection. The block
//! takes the collection's preparation lease at its first write, and every
//! later statement reuses it. The block's COMMIT publishes the candidate.

use std::sync::Arc;

use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;
use tokio::sync::OwnedMutexGuard;

use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::columnar_ops::writes::RowRemovals;
use crate::query::document_ops::source_commit::{
    commit_prepared_columnar, prepare_columnar_commit,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::AnyPublication;

use super::block::{BlockState, StagedColumnar};

/// The candidate one columnar statement writes.
pub(crate) enum ColumnarWrite {
    /// The statement's own candidate. It commits when the statement ends,
    /// with the R-tree entries and vector nodes its deletes remove.
    Statement {
        prepared: PreparedColumnarMutation,
        removals: RowRemovals,
    },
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
            return Ok(Self::Statement {
                prepared: engine.columnar.prepare_mutation(collection).await?,
                removals: RowRemovals::default(),
            });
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
            Self::Statement { prepared, .. } => prepared,
            Self::Block { staged, .. } => &mut staged.prepared,
        }
    }

    /// The schema of the candidate's collection.
    pub(crate) fn schema(&self) -> &ColumnarSchema {
        match self {
            Self::Statement { prepared, .. } => prepared.schema(),
            Self::Block { staged, .. } => staged.prepared.schema(),
        }
    }

    /// Stage the R-tree entries and vector nodes of rows the statement
    /// deleted, for the commit that ends the rows.
    ///
    /// A statement keeps them for its own commit. A block stages the R-tree
    /// steps with its spatial writes and the node deletes with its
    /// candidate. It takes the vector lease when a node delete stages, as
    /// every vector write of a block does.
    pub(crate) async fn stage_removals<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        removals: RowRemovals,
    ) {
        match self {
            Self::Statement { removals: own, .. } => own.extend(removals),
            Self::Block { state, staged } => {
                let RowRemovals {
                    spatial, vectors, ..
                } = removals;
                state.spatial.extend(spatial);
                if !vectors.is_empty() {
                    state.hold_vector_lease(engine).await;
                }
                for (key, mutations) in vectors {
                    staged
                        .vector_removals
                        .entry(key)
                        .or_default()
                        .extend(mutations);
                }
            }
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
            Self::Statement { prepared, removals } => {
                if !changed {
                    return Ok(());
                }
                if removals.is_empty() {
                    return commit_prepared_columnar(
                        engine,
                        permit,
                        collection,
                        prepared,
                        written,
                        &[],
                    )
                    .await;
                }
                commit_removing(engine, permit, collection, prepared, written, removals).await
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

/// Commit `prepared` with the R-tree removals and vector node deletes of
/// the rows it ended, in one batch under `permit`.
///
/// The live R-trees and graphs change only after the batch commits. The
/// statement takes the vector lease after the collection's preparation
/// lease, as a columnar row write does.
async fn commit_removing<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    prepared: PreparedColumnarMutation,
    written: &[Vec<Value>],
    removals: RowRemovals,
) -> Result<(), LiteError> {
    let ddl = Arc::clone(&engine.indexes.durable_ddl).read_owned().await;
    let columnar =
        prepare_columnar_commit(engine, permit, collection, prepared, written, vec![ddl]).await?;
    let mut merged = super::commit::empty_commit(engine, permit);
    merged.absorb_source(columnar)?;

    let RowRemovals {
        spatial: steps,
        vectors,
        ordinal,
    } = removals;
    let mut spatial = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
    spatial.stage(steps)?;
    merged.writes.extend(spatial.take_writes()?);
    merged.chain_finalizer(Box::new(spatial));

    let mut group = PreparedVectorGroup::begin(&engine.vector_state).await;
    RowRemovals::stage_vectors(vectors, &mut group).await?;
    let (writes, sources, lease) = group.into_parts();
    merged.writes.extend(writes);
    merged
        .publication
        .get_or_insert_with(Vec::new)
        .extend(sources.into_iter().map(AnyPublication::new));
    merged.retained_guards.push(Box::new(lease));
    merged.execute().await
}
