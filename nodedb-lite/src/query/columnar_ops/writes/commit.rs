// SPDX-License-Identifier: Apache-2.0
//! The one batch of a columnar write and the entries its rows derive.

use std::sync::Arc;

use nodedb_types::value::Value;

use crate::engine::columnar::ColumnarEngine;
use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::spatial::prepared::{PreparedSpatialMutation, SpatialHandles};
use crate::engine::vector::VectorState;
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

use super::derived::RowDerived;

/// The engines one columnar write batch changes.
pub(crate) struct SourceParts<'a, S: StorageEngine> {
    pub(crate) columnar: &'a ColumnarEngine<S>,
    pub(crate) spatial: SpatialHandles,
    pub(crate) vector_state: &'a Arc<VectorState<S>>,
}

impl<'a, S: StorageEngine> SourceParts<'a, S> {
    /// The parts of `engine`.
    pub(crate) fn of(engine: &'a LiteQueryEngine<S>) -> Self {
        Self {
            columnar: &engine.columnar,
            spatial: engine.spatial_handles(),
            vector_state: &engine.vector_state,
        }
    }
}

/// Commit `prepared`, the outbound entries of `written`, and `derived` in
/// one batch under `permit`.
///
/// The R-tree steps are checked against the live R-trees before the batch.
/// The live R-trees and vector graphs change once the batch commits, so no
/// entry outlives its row and no row lands without its entries. The vector
/// lease follows the collection's preparation lease, which `prepared`
/// holds. A write that derives no vector change takes no vector lease.
pub(crate) async fn commit_derived<S: StorageEngine>(
    parts: SourceParts<'_, S>,
    permit: &TextMutationPermit,
    collection: &str,
    prepared: PreparedColumnarMutation,
    written: &[Vec<Value>],
    derived: RowDerived,
) -> Result<(), LiteError> {
    let SourceParts {
        columnar,
        spatial,
        vector_state,
    } = parts;
    let RowDerived {
        spatial: steps,
        vectors,
        ordinal,
    } = derived;
    let mut spatial = PreparedSpatialMutation::new(spatial, ordinal);
    spatial.stage(steps)?;
    let _index_lease = prepared.retain_lease();
    let mut guards: Vec<Box<dyn Send>> = Vec::new();
    let mut vector_writes = Vec::new();
    let mut vector_sources = Vec::new();
    if !vectors.is_empty() {
        let mut group = PreparedVectorGroup::begin(vector_state).await;
        RowDerived::stage_vectors(vector_state, vectors, &mut group).await?;
        let (writes, sources, lease) = group.into_parts();
        vector_writes = writes;
        vector_sources = sources;
        guards.push(Box::new(lease));
    }
    let source = columnar
        .prepare_source_commit(collection, prepared, written, vector_writes)
        .await?;
    let mut writes = source.writes;
    writes.extend(spatial.take_writes()?);
    guards.insert(0, Box::new(source.lease));
    OwnedPreparedSource {
        storage: source.storage,
        registry: source.registry,
        writes,
        publication: ((source.publication, vector_sources), spatial),
        #[cfg(not(target_arch = "wasm32"))]
        queues: source.queues,
        guards,
    }
    .execute_admitted(permit)
    .await
}
