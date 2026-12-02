// SPDX-License-Identifier: Apache-2.0
//! The one batch of a columnar write and the entries its rows derive.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use nodedb_types::value::Value;

use crate::engine::columnar::ColumnarEngine;
use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::SparseVectorState;
use crate::engine::spatial::prepared::{PreparedSpatialMutation, SpatialHandles};
use crate::engine::vector::prepared_source::{
    PreparedVectorGroup, PreparedVectorSource, VectorSourceMutation,
};
use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::index::IndexCatalog;
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::{ColumnarDerivedContext, prepare_columnar_derived_with};
use crate::storage::engine::{StorageEngine, WriteOp};

use super::derived::RowDerived;

/// The engines one columnar write batch changes.
pub(crate) struct SourceParts<'a, S: StorageEngine> {
    pub(crate) columnar: &'a ColumnarEngine<S>,
    pub(crate) crdt: &'a Arc<Mutex<CrdtEngine>>,
    pub(crate) fts: &'a Arc<FtsState>,
    pub(crate) indexes: &'a Arc<IndexCatalog>,
    pub(crate) sparse: &'a Arc<SparseVectorState>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fts_outbound: Option<&'a crate::sync::FtsOutbound<S>>,
    pub(crate) spatial: SpatialHandles,
    pub(crate) vector_state: &'a Arc<VectorState<S>>,
}

impl<'a, S: StorageEngine> SourceParts<'a, S> {
    /// The parts of `engine`.
    pub(crate) fn of(engine: &'a LiteQueryEngine<S>) -> Self {
        Self {
            columnar: &engine.columnar,
            crdt: &engine.crdt,
            fts: &engine.fts_state,
            indexes: &engine.indexes,
            sparse: &engine.sparse_state,
            #[cfg(not(target_arch = "wasm32"))]
            fts_outbound: engine.fts_outbound.as_deref(),
            spatial: engine.spatial_handles(),
            vector_state: &engine.vector_state,
        }
    }
}

/// The vector part of one columnar write batch.
pub(crate) struct VectorParts<S: StorageEngine> {
    /// The batch writes of every staged vector source.
    pub(crate) writes: Vec<WriteOp>,
    /// The vector sources the batch publishes once it commits.
    pub(crate) sources: Vec<PreparedVectorSource<S>>,
    /// The vector lease, held until the batch resolves. Empty when no node
    /// changes.
    pub(crate) guards: Vec<Box<dyn Send>>,
}

impl RowDerived {
    /// Stage `vectors`, the node changes of a write's rows, as the vector
    /// part of the write's batch.
    ///
    /// A part with node changes takes the vector lease. The caller holds
    /// the collection's preparation lease first, as every columnar row
    /// write does. A part with no node change takes no lease.
    pub(crate) async fn vector_parts<S: StorageEngine>(
        vector_state: &Arc<VectorState<S>>,
        vectors: BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>,
    ) -> Result<VectorParts<S>, LiteError> {
        if vectors.is_empty() {
            return Ok(VectorParts {
                writes: Vec::new(),
                sources: Vec::new(),
                guards: Vec::new(),
            });
        }
        let mut group = PreparedVectorGroup::begin(vector_state).await;
        Self::stage_vectors(vector_state, vectors, &mut group).await?;
        let (writes, sources, lease) = group.into_parts();
        Ok(VectorParts {
            writes,
            sources,
            guards: vec![Box::new(lease)],
        })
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
        crdt,
        fts,
        indexes,
        sparse,
        #[cfg(not(target_arch = "wasm32"))]
        fts_outbound,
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
    let VectorParts {
        writes: vector_writes,
        sources: vector_sources,
        guards: vector_guards,
    } = RowDerived::vector_parts(vector_state, vectors).await?;
    let source = columnar
        .prepare_source_commit(collection, prepared, written, vector_writes)
        .await?;
    let derived_text = prepare_columnar_derived_with(
        ColumnarDerivedContext {
            storage: &source.storage,
            fts,
            indexes,
            sparse,
            #[cfg(not(target_arch = "wasm32"))]
            fts_outbound,
            crs: spatial.crs_mut(),
        },
        collection,
        &source.schema,
        &source.profile,
        &source.effects,
    )
    .await?;
    let mut writes = source.writes;
    writes.extend(spatial.take_writes()?);
    let mut retained_guards: Vec<Box<dyn Send>> = vec![Box::new(source.lease)];
    retained_guards.extend(vector_guards);
    OwnedSourceCommit {
        storage: source.storage,
        publication: Some(((source.publication, vector_sources), spatial)),
        retained_guards,
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: source
            .queues
            .into_iter()
            .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native)
            .collect(),
        crdt: Arc::clone(crdt),
        fts: Arc::clone(fts),
        indexes: Arc::clone(indexes),
        sparse: Arc::clone(sparse),
        units: Vec::new(),
        prerequisite_memory: None,
        derived: vec![derived_text],
        writes,
        permit: permit.clone(),
        guards: Vec::new(),
        finalizer: None,
    }
    .execute()
    .await
}
