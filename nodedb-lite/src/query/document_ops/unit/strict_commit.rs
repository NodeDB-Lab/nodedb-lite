// SPDX-License-Identifier: Apache-2.0

//! One storage batch for a strict statement's rows and every write they imply.
//!
//! The batch holds the row puts and deletes, the history versions of a
//! bitemporal collection, the secondary-index entries, the derived text and
//! sparse writes, the source rows and configs of the VECTOR columns, and the
//! spatial source rows of the GEOMETRY columns. The vector nodes and R-tree
//! entries derive from the rows' images. The index catalog, the text and
//! sparse managers, each live vector graph and each live R-tree change only
//! after that batch commits.

use std::collections::BTreeMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId, Value};
use tokio::sync::{OwnedMutexGuard, OwnedRwLockReadGuard};

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::index_integration::has_vector_column;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
use crate::engine::spatial::prepared::PreparedSpatialMutation;
use crate::engine::strict::prepared::{PreparedStrictUnit, StrictRowChange, public_row};
use crate::engine::vector::prepared_source::PreparedVectorGroup;
use crate::error::LiteError;
use crate::index::durable::{PreparedDurableRows, RowImage};
use crate::index::{IndexCatalog, IndexEngine};
use crate::query::columnar_ops::writes::RowDerived;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::stage_collection_clear;
use crate::query::spatial_ops::writes::SpatialQueue;
use crate::query::text_index::prepare_strict_derived_publication;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

use super::super::source_commit::{OwnedSourceCommit, SourceCommitFinalizer};
use super::strict_derived::{DerivedEntries, derived_ordinal, strict_derived};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;

/// How a strict statement changes the vector indexes of its collection.
#[derive(Clone, Copy)]
pub(crate) enum StrictVectorWrites {
    /// Each changed row moves the nodes of its VECTOR columns.
    Rows,
    /// Every vector bucket of the collection restarts empty.
    Clear,
}

/// The locks a strict statement holds from staging through publication.
pub(crate) struct StrictCommitLocks<S: StorageEngine> {
    vectors: Option<PreparedVectorGroup<S>>,
    build: OwnedRwLockReadGuard<()>,
    ddl: OwnedRwLockReadGuard<()>,
    rows: OwnedMutexGuard<()>,
    /// The R-tree clear of a clear statement, applied after the batch. The
    /// R-tree entries of changed rows derive from the rows.
    spatial: Option<PreparedSpatialMutation>,
    /// The outbound entries of `spatial`, in the statement's batch.
    spatial_queues: Vec<SpatialQueue<S>>,
    /// The clear of the collection's sparse entries, applied after the batch.
    sparse: Option<PreparedSparseClear>,
}

impl<S: StorageEngine> StrictCommitLocks<S> {
    /// Take the vector lease when the statement writes vectors, then the index locks.
    ///
    /// The vector lease comes first, as every vector source takes it.
    pub(crate) async fn acquire(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        vectors: StrictVectorWrites,
    ) -> Result<Self, LiteError> {
        engine.fts_state.commits.check_available()?;
        let writes_vectors = match vectors {
            StrictVectorWrites::Clear => true,
            StrictVectorWrites::Rows => engine
                .strict
                .schema(collection)
                .is_some_and(|schema| has_vector_column(&schema.columns)),
        };
        let vectors = if writes_vectors {
            Some(PreparedVectorGroup::begin(&engine.vector_state).await)
        } else {
            None
        };
        let build = Arc::clone(&engine.indexes.bitemporal_build)
            .read_owned()
            .await;
        let ddl = Arc::clone(&engine.indexes.durable_ddl).read_owned().await;
        let rows = Arc::clone(&engine.indexes.durable_rows).lock_owned().await;
        Ok(Self {
            vectors,
            build,
            ddl,
            rows,
            spatial: None,
            spatial_queues: Vec::new(),
            sparse: None,
        })
    }

    /// Commit `spatial`, the checked R-tree clear of a clear statement, with
    /// `queues`, the outbound deletes of its source rows, in the statement's
    /// batch. The live R-trees take the clear once the batch commits.
    pub(crate) fn with_spatial_clear(
        mut self,
        spatial: PreparedSpatialMutation,
        queues: Vec<SpatialQueue<S>>,
    ) -> Self {
        self.spatial = Some(spatial);
        self.spatial_queues = queues;
        self
    }

    /// Commit `sparse`, the clear of the collection's sparse entries and
    /// their source rows, in the statement's batch. The live indexes drop
    /// the collection once it commits.
    pub(crate) fn with_sparse_clear(mut self, sparse: PreparedSparseClear) -> Self {
        self.sparse = Some(sparse);
        self
    }
}

/// The index entries of strict rows, published once their batch commits.
pub(super) struct StrictPublication {
    indexes: Arc<IndexCatalog>,
    candidate: PreparedDurableRows,
    _rows: OwnedMutexGuard<()>,
}

impl StrictPublication {
    /// Publish `candidate` to `indexes` after the batch, holding `rows` until then.
    pub(super) fn new(
        indexes: Arc<IndexCatalog>,
        candidate: PreparedDurableRows,
        rows: OwnedMutexGuard<()>,
    ) -> Self {
        Self {
            indexes,
            candidate,
            _rows: rows,
        }
    }
}

impl SourceCommitFinalizer for StrictPublication {
    /// The row lease drops after the gate.
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let this = *self;
        this.indexes.publish_durable_rows(this.candidate);
        let mut notes = PublishNotes::new();
        notes.defer_drop(this._rows);
        notes
    }
    fn abandon(self: Box<Self>) {}
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

/// One row's images around the whole statement.
pub(crate) struct StatementRow {
    pub(super) document_id: String,
    pub(super) before: Option<Value>,
    pub(super) after: Option<Value>,
}

/// The first and last image of each row `changes` touched, by storage id.
pub(crate) fn statement_rows(changes: &[StrictRowChange]) -> BTreeMap<String, StatementRow> {
    let mut rows: BTreeMap<String, StatementRow> = BTreeMap::new();
    for change in changes {
        rows.entry(change.storage_id.clone())
            .and_modify(|row| row.after = change.after.clone())
            .or_insert_with(|| StatementRow {
                document_id: change.document_id.clone(),
                before: change.before.clone(),
                after: change.after.clone(),
            });
    }
    rows
}

/// The index images of `rows` of strict collection `collection`.
pub(super) fn row_images(collection: &str, rows: &BTreeMap<String, StatementRow>) -> Vec<RowImage> {
    rows.iter()
        .map(|(storage_id, row)| RowImage {
            collection: collection.to_owned(),
            doc_id: storage_id.clone(),
            row: row.after.clone(),
        })
        .collect()
}

/// The published public image of strict row `id` of `collection`.
///
/// A unique check confirms each conflict it finds against this image.
pub(super) async fn published_row<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: String,
    id: String,
) -> Result<Option<Value>, LiteError> {
    let schema = engine
        .strict
        .schema(&collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", &collection))?;
    Ok(engine
        .strict
        .row_by_doc_id(&collection, &id)
        .await?
        .map(|values| public_row(&schema, &values)))
}

/// Commit every change `source` staged, with the writes they imply, in one batch.
///
/// Every check runs before the batch, so a refusal writes nothing.
pub(crate) async fn commit_strict_unit<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    mut source: PreparedStrictUnit<S>,
    locks: StrictCommitLocks<S>,
    vectors: StrictVectorWrites,
) -> Result<(), LiteError> {
    let StrictCommitLocks {
        vectors: group,
        build,
        ddl,
        rows,
        spatial,
        spatial_queues,
        sparse,
    } = locks;
    let columns = source.schema().columns.clone();
    if group.is_none() && has_vector_column(&columns) {
        return Err(LiteError::RetryableRefusal {
            detail: format!(
                "strict schema '{collection}' gained a vector column during preparation; retry the statement"
            ),
        });
    }
    if source.changes().is_empty() {
        // A clear of an empty collection still resets its vector buckets,
        // and still removes the R-tree and sparse entries other writes
        // indexed under its name. All three commit in one batch, so no
        // commit publishes an ordinal drawn for another.
        let cleared = match (vectors, group) {
            (StrictVectorWrites::Clear, Some(mut group)) => {
                stage_collection_clear(
                    &mut group,
                    permit.ordinal_admission(),
                    &engine.vector_state,
                    collection,
                )
                .await?;
                Some(group)
            }
            _ => None,
        };
        let clears = OverlayClears {
            vectors: cleared,
            spatial,
            spatial_queues,
            sparse,
        };
        commit_overlay_clears(engine, permit, clears).await?;
        if matches!(vectors, StrictVectorWrites::Clear) {
            use crate::nodedb::lock_ext::LockExt;

            let mut manager = engine.fts_state.manager.lock_or_recover();
            if manager.is_suspended(collection) {
                manager.drop_collection(collection)?;
                manager.ensure_declaration_indices()?;
            }
        }
        return Ok(());
    }
    source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
    let statement_rows = statement_rows(source.changes());
    let images = row_images(collection, &statement_rows);
    let mut scalar = engine
        .indexes
        .prepare_durable_rows(
            IndexEngine::Strict,
            source.take_writes(),
            images,
            |collection, id| published_row(engine, collection, id),
        )
        .await?;
    let public_changes: Vec<_> = statement_rows
        .values()
        .map(|row| (row.document_id.as_str(), row.after.clone()))
        .collect();
    // Raw strict writes do not enqueue automatic full-text sync entries.
    let mut derived = prepare_strict_derived_publication(
        engine,
        collection,
        &public_changes,
        source.text_stamp(),
        false,
    )
    .await?;
    let mut writes = scalar.take_writes();
    writes.extend(derived.take_writes());
    // Each changed row moves the R-tree entries and vector nodes it derives.
    // A clear resets the collection's overlays instead.
    let RowDerived {
        spatial: steps,
        vectors: nodes,
        ordinal,
    } = match vectors {
        StrictVectorWrites::Rows => strict_derived(
            &engine.crs_context(),
            collection,
            &columns,
            &statement_rows,
            DerivedEntries::All,
            || derived_ordinal(&source, permit.ordinal_admission()),
        )?,
        StrictVectorWrites::Clear => RowDerived::default(),
    };
    let mut publication = Vec::new();
    let mut retained_guards: Vec<Box<dyn Send>> = Vec::new();
    if let Some(mut group) = group {
        match vectors {
            StrictVectorWrites::Rows => {
                RowDerived::stage_vectors(&engine.vector_state, nodes, &mut group).await?;
            }
            StrictVectorWrites::Clear => {
                stage_collection_clear(
                    &mut group,
                    permit.ordinal_admission(),
                    &engine.vector_state,
                    collection,
                )
                .await?;
            }
        }
        let (vector_writes, sources, lease) = group.into_parts();
        writes.extend(vector_writes);
        publication = sources;
        retained_guards.push(Box::new(lease));
    }
    // A strict R-tree entry queues no sync entry: Origin derives it from the row.
    let spatial = match (spatial, steps.is_empty()) {
        (spatial, true) => spatial,
        (Some(mut spatial), false) => {
            spatial.stage(steps)?;
            Some(spatial)
        }
        (None, false) => {
            let mut rows = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
            rows.stage(steps)?;
            Some(rows)
        }
    };
    let spatial = match spatial {
        Some(mut spatial) if !spatial.is_empty() => {
            writes.extend(spatial.take_writes()?);
            Some(spatial)
        }
        _ => None,
    };
    let sparse = sparse.map(|mut sparse| {
        writes.extend(sparse.take_writes());
        sparse
    });
    source.check_owner(&engine.strict, &engine.storage, &engine.indexes)?;
    let mut commit = OwnedSourceCommit {
        publication: Some(publication),
        retained_guards,
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: spatial_queues
            .into_iter()
            .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native)
            .collect(),
        storage: Arc::clone(&engine.storage),
        crdt: Arc::clone(&engine.crdt),
        fts: Arc::clone(&engine.fts_state),
        indexes: Arc::clone(&engine.indexes),
        sparse: Arc::clone(&engine.sparse_state),
        units: Vec::new(),
        prerequisite_memory: Some(ScopedMemory::new(
            Arc::clone(&engine.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Crdt,
        )),
        derived: vec![derived],
        writes,
        permit: permit.clone(),
        guards: vec![build, ddl],
        finalizer: Some(Box::new(StrictPublication::new(
            Arc::clone(&engine.indexes),
            scalar,
            rows,
        ))),
    };
    if let Some(spatial) = spatial {
        commit.chain_finalizer(Box::new(spatial));
    }
    if let Some(sparse) = sparse {
        commit.chain_finalizer(Box::new(sparse));
    }
    if matches!(vectors, StrictVectorWrites::Clear) {
        commit.chain_finalizer(Box::new(crate::query::text_index::ClearTextSuspended::new(
            Arc::clone(&engine.fts_state),
            collection,
            true,
        )));
    }
    commit.execute().await
}

/// The clears of a strict clear that changed no row.
struct OverlayClears<S: StorageEngine> {
    /// The reset of the collection's vector buckets.
    vectors: Option<PreparedVectorGroup<S>>,
    spatial: Option<PreparedSpatialMutation>,
    spatial_queues: Vec<SpatialQueue<S>>,
    sparse: Option<PreparedSparseClear>,
}

/// Commit the vector, R-tree and sparse clears of a strict clear that
/// changed no row, in one batch under `permit`. A clear that changes
/// nothing writes nothing.
async fn commit_overlay_clears<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    clears: OverlayClears<S>,
) -> Result<(), LiteError> {
    let OverlayClears {
        vectors,
        spatial,
        spatial_queues,
        sparse,
    } = clears;
    let spatial = spatial.filter(|spatial| !spatial.is_empty());
    let sparse = sparse.filter(|sparse| !sparse.is_empty());
    let mut writes = Vec::new();
    let mut guards: Vec<Box<dyn Send>> = Vec::new();
    let vectors = match vectors.filter(|group| !group.is_empty()) {
        Some(group) => {
            let (vector_writes, sources, lease) = group.into_parts();
            writes.extend(vector_writes);
            guards.push(Box::new(lease));
            Some(sources)
        }
        None => None,
    };
    let spatial = match spatial {
        Some(mut spatial) => {
            writes.extend(spatial.take_writes()?);
            Some(spatial)
        }
        None => None,
    };
    let sparse = sparse.map(|mut sparse| {
        writes.extend(sparse.take_writes());
        sparse
    });
    if vectors.is_none() && spatial.is_none() && sparse.is_none() {
        return Ok(());
    }
    // Lite on wasm keeps no spatial outbound queue.
    #[cfg(target_arch = "wasm32")]
    drop(spatial_queues);
    OwnedPreparedSource {
        storage: Arc::clone(&engine.storage),
        registry: Arc::clone(&engine.fts_state.commits),
        writes,
        publication: (vectors, (spatial, sparse)),
        #[cfg(not(target_arch = "wasm32"))]
        queues: spatial_queues,
        guards,
    }
    .execute_admitted(permit)
    .await
}
