// SPDX-License-Identifier: Apache-2.0

//! The columnar candidate of one SQL write, inside or outside a block.
//!
//! Outside a block the statement prepares its own candidate and commits it.
//! Inside a block the block keeps one candidate per collection. The block
//! takes the collection's preparation lease at its first write, and every
//! later statement reuses it. The block's COMMIT publishes the candidate.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Value;
use nodedb_types::columnar::ColumnarSchema;
use tokio::sync::OwnedMutexGuard;

use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::columnar_ops::writes::RowDerived;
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
    /// with the R-tree entries and vector nodes its rows derive.
    Statement {
        prepared: PreparedColumnarMutation,
        derived: RowDerived,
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
                derived: RowDerived::default(),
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

    /// The candidate the statement changes, to read.
    fn candidate(&self) -> &PreparedColumnarMutation {
        match self {
            Self::Statement { prepared, .. } => prepared,
            Self::Block { staged, .. } => &staged.prepared,
        }
    }

    /// The schema of the candidate's collection.
    pub(crate) fn schema(&self) -> &ColumnarSchema {
        self.candidate().schema()
    }

    /// How many row effects the candidate staged. A statement reads it
    /// before it writes, and [`Self::stage_effects`] derives from the
    /// effects staged after it.
    pub(crate) fn mark(&self) -> usize {
        self.candidate().effects().len()
    }

    /// Stage the R-tree entries and vector nodes of every row effect the
    /// candidate staged from `mark` on, for the commit that writes the rows.
    ///
    /// `priors` holds, by storage id, the image each row held before the
    /// statement. A row with no entry was absent.
    ///
    /// Fails with `DataException` for a geometry in an undefined SRID, or a
    /// value that is not a vector of its column's width.
    pub(crate) async fn stage_effects<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        mark: usize,
        priors: &HashMap<String, Vec<Value>>,
    ) -> Result<(), LiteError> {
        let candidate = self.candidate();
        let derived = RowDerived::of_effects(
            &engine.crs_context(),
            collection,
            &candidate.schema().columns,
            candidate.effects().get(mark..).unwrap_or_default(),
            priors,
        )?;
        self.stage_derived(engine, derived).await;
        Ok(())
    }

    /// Stage the R-tree entries and vector nodes the statement's rows
    /// derive, for the commit that writes the rows.
    ///
    /// A statement keeps them for its own commit. A block stages the R-tree
    /// steps with its spatial writes and the node changes with its
    /// candidate. It takes the vector lease when a node change stages, as
    /// every vector write of a block does.
    async fn stage_derived<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        derived: RowDerived,
    ) {
        match self {
            Self::Statement { derived: own, .. } => own.extend(derived),
            Self::Block { state, staged } => {
                let RowDerived {
                    spatial, vectors, ..
                } = derived;
                state.spatial.extend(spatial);
                if !vectors.is_empty() {
                    state.hold_vector_lease(engine).await;
                }
                for (key, mutations) in vectors {
                    staged
                        .derived_vectors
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
            Self::Statement { prepared, derived } => {
                if !changed {
                    return Ok(());
                }
                if derived.is_empty() {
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
                commit_deriving(engine, permit, collection, prepared, written, derived).await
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

/// Commit `prepared` with the R-tree steps and vector node changes its rows
/// derive, in one batch under `permit`.
///
/// The live R-trees and graphs change only after the batch commits. The
/// statement takes the vector lease after the collection's preparation
/// lease, as a columnar row write does. A statement with no node change
/// takes no vector lease.
async fn commit_deriving<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    prepared: PreparedColumnarMutation,
    written: &[Vec<Value>],
    derived: RowDerived,
) -> Result<(), LiteError> {
    let ddl = Arc::clone(&engine.indexes.durable_ddl).read_owned().await;
    let columnar =
        prepare_columnar_commit(engine, permit, collection, prepared, written, vec![ddl]).await?;
    let mut merged = super::commit::empty_commit(engine, permit);
    merged.absorb_source(columnar)?;

    let RowDerived {
        spatial: steps,
        vectors,
        ordinal,
    } = derived;
    let mut spatial = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
    spatial.stage(steps)?;
    merged.writes.extend(spatial.take_writes()?);
    merged.chain_finalizer(Box::new(spatial));

    if !vectors.is_empty() {
        let mut group = PreparedVectorGroup::begin(&engine.vector_state).await;
        RowDerived::stage_vectors(&engine.vector_state, vectors, &mut group).await?;
        let (writes, sources, lease) = group.into_parts();
        merged.writes.extend(writes);
        merged
            .publication
            .get_or_insert_with(Vec::new)
            .extend(sources.into_iter().map(AnyPublication::new));
        merged.retained_guards.push(Box::new(lease));
    }
    merged.execute().await
}
