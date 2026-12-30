// SPDX-License-Identifier: Apache-2.0

//! The staged writes of one transaction block, and the registry that finds
//! them from the block's admission.
//!
//! An open block holds the engine-wide text mutation admission. Every SQL
//! write path already carries that admission. A schemaless document,
//! strict, columnar-family or vector-primary write asks the registry for the
//! block of its admission, and stages into it instead of committing. A KV
//! write finds the block in task-local scope. A write under any other
//! admission finds no block.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Weak};

use loro::LoroValue;
use nodedb_types::value::Value;
use tokio::sync::{MutexGuard, OwnedMutexGuard};

#[cfg(feature = "columnar")]
use crate::engine::columnar::store::PreparedColumnarMutation;
use crate::engine::fts::coordinator::{AdmissionRef, TextMutationPermit};
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::SpatialStep;
use crate::engine::strict::prepared::StrictCandidate;
#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::{VectorPreparationLease, VectorSourceMutation};
use crate::error::{LiteError, TxnError};
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::{HistoryCheckpoint, HistoryWrite};
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::engine::LiteQueryEngine;
use crate::query::kv_ops::source::{WriteOrderLease, block_order, flush_engine};
use crate::storage::engine::StorageEngine;

#[cfg(feature = "graph")]
use super::graph::StagedGraph;
use super::kv::StagedKv;
use super::sparse::StagedSparse;
use super::truncate::marker::TruncateMarker;
#[cfg(feature = "vector")]
use super::vector::StagedVectors;
use super::view::CandidateRows;

/// The staged candidate of one columnar-family collection of a block.
#[cfg(feature = "columnar")]
pub(crate) struct StagedColumnar {
    /// The candidate state. It holds the collection's preparation lease.
    pub(crate) prepared: PreparedColumnarMutation,
    /// Every row the block's statements wrote, for the outbound queues.
    pub(crate) written: Vec<Vec<Value>>,
    /// Whether a statement changed a row. An unchanged candidate publishes nothing.
    pub(crate) changed: bool,
    /// The flushed segments a truncate of the block retired. COMMIT removes
    /// their bytes once the batch is durable.
    pub(crate) retired: Vec<u32>,
    /// The vector node changes of the rows the block's statements wrote and
    /// ended, per index, in statement order. COMMIT stages them into the
    /// block's vector group.
    #[cfg(feature = "vector")]
    pub(crate) derived_vectors: BTreeMap<VectorIndexKey, Vec<VectorSourceMutation>>,
}

#[cfg(feature = "columnar")]
impl StagedColumnar {
    /// A candidate with nothing staged yet.
    pub(crate) fn new(prepared: PreparedColumnarMutation) -> Self {
        Self {
            prepared,
            written: Vec::new(),
            changed: false,
            retired: Vec::new(),
            #[cfg(feature = "vector")]
            derived_vectors: BTreeMap::new(),
        }
    }

    fn fork(&self) -> Result<Self, LiteError> {
        Ok(Self {
            prepared: self.prepared.fork()?,
            written: self.written.clone(),
            changed: self.changed,
            retired: self.retired.clone(),
            #[cfg(feature = "vector")]
            derived_vectors: self.derived_vectors.clone(),
        })
    }
}

/// What a block staged so far.
#[derive(Default)]
pub(crate) struct BlockState {
    /// The native candidates of every schemaless collection the block wrote.
    /// `None` until the block's first write. It holds the bitemporal build
    /// guard and the DDL guard for every engine's writes of the block.
    pub(crate) history: Option<HistoryWrite>,
    /// The resolved valid interval of every row the block wrote, per collection.
    pub(crate) valid_times: HashMap<String, RowValidTimes>,
    /// Newly inferred `'any'` field names staged per schemaless collection.
    pub(crate) inferred_fields: BTreeMap<String, BTreeSet<String>>,
    /// The candidate of every strict collection the block wrote.
    pub(crate) strict: BTreeMap<String, StrictCandidate>,
    /// The candidate of every columnar-family collection the block wrote.
    #[cfg(feature = "columnar")]
    pub(crate) columnar: BTreeMap<String, StagedColumnar>,
    /// The secondary-index row lock, from the block's first strict write.
    /// Unique checks of strict rows run under it.
    pub(crate) index_rows: Option<OwnedMutexGuard<()>>,
    /// The staged writes of every KV collection the block wrote.
    pub(crate) kv: BTreeMap<String, StagedKv>,
    /// The KV write-order lock, from the block's first write.
    pub(crate) kv_order: Option<WriteOrderLease>,
    /// The staged vector changes of every vector-primary index the block wrote.
    #[cfg(feature = "vector")]
    pub(crate) vectors: BTreeMap<VectorIndexKey, StagedVectors>,
    /// The vector preparation lease, from the block's first vector write.
    #[cfg(feature = "vector")]
    pub(crate) vector_lease: Option<VectorPreparationLease>,
    /// The marker of every collection a `TRUNCATE` of the block cleared.
    pub(crate) truncates: BTreeMap<String, TruncateMarker>,
    /// The CSR passes and edge history of the block's edge writes.
    #[cfg(feature = "graph")]
    pub(crate) graph: StagedGraph,
    /// The R-tree changes of the block's spatial writes and columnar rows,
    /// in statement order.
    #[cfg(feature = "spatial")]
    pub(crate) spatial: Vec<SpatialStep>,
    /// The block's public sparse writes, in statement order.
    pub(crate) sparse: Vec<StagedSparse>,
}

/// A savepoint copy of a block's staged state.
pub(crate) struct BlockCheckpoint {
    history: Option<HistoryCheckpoint>,
    valid_times: HashMap<String, RowValidTimes>,
    inferred_fields: BTreeMap<String, BTreeSet<String>>,
    strict: BTreeMap<String, StrictCandidate>,
    #[cfg(feature = "columnar")]
    columnar: BTreeMap<String, StagedColumnar>,
    kv: BTreeMap<String, StagedKv>,
    #[cfg(feature = "vector")]
    vectors: BTreeMap<VectorIndexKey, StagedVectors>,
    truncates: BTreeMap<String, TruncateMarker>,
    #[cfg(feature = "graph")]
    graph: StagedGraph,
    #[cfg(feature = "spatial")]
    spatial: Vec<SpatialStep>,
    sparse: Vec<StagedSparse>,
}

impl BlockState {
    /// The proof of the block's admission, for a system-time draw of its
    /// statements. Errors before the block's first write takes its guards.
    pub(crate) fn ordinal_admission(&self) -> Result<OrdinalAdmission<'_>, LiteError> {
        self.history
            .as_ref()
            .map(HistoryWrite::ordinal_admission)
            .ok_or_else(|| LiteError::Corrupted {
                detail: "a transaction block drew a system-time ordinal before its first write \
                         took the block's guards"
                    .into(),
            })
    }

    /// Take the guards every write of the block holds, before its first write.
    ///
    /// The KV write-order lock comes first. Public KV writes take it before
    /// the DDL guard, so a block that took it later could deadlock. The
    /// public KV buffer then commits on its own, so it stays empty until the
    /// block ends. The bitemporal build guard and the DDL guard follow.
    pub(crate) async fn begin_write<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
    ) -> Result<(), LiteError> {
        if self.history.is_none() {
            if self.kv_order.is_none() {
                let order = block_order(&engine.kv_local, &engine.fts_state.commits).await?;
                flush_engine(engine, Arc::clone(&order)).await?;
                self.kv_order = Some(order);
            }
            self.history = Some(HistoryWrite::begin_block(engine, permit).await?);
        }
        Ok(())
    }

    /// Take the vector preparation lease before the block's first vector write.
    ///
    /// Only a holder of the text mutation admission takes the lease, and the
    /// block holds that admission. So the lease cannot wait on a guard the
    /// block holds.
    #[cfg(feature = "vector")]
    pub(crate) async fn hold_vector_lease<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
    ) {
        if self.vector_lease.is_none() {
            self.vector_lease = Some(engine.vector_state.prepare_source_lease().await);
        }
    }

    /// Take the secondary-index row lock before the block's first strict write.
    ///
    /// It comes after the guards of [`Self::begin_write`], in the order a
    /// single strict statement takes them.
    pub(crate) async fn hold_index_rows<S: StorageEngine>(&mut self, engine: &LiteQueryEngine<S>) {
        if self.index_rows.is_none() {
            self.index_rows = Some(Arc::clone(&engine.indexes.durable_rows).lock_owned().await);
        }
    }

    pub(crate) fn checkpoint(&self) -> Result<BlockCheckpoint, LiteError> {
        Ok(BlockCheckpoint {
            history: self
                .history
                .as_ref()
                .map(HistoryWrite::checkpoint)
                .transpose()?,
            valid_times: self.valid_times.clone(),
            inferred_fields: self.inferred_fields.clone(),
            strict: self.strict.clone(),
            #[cfg(feature = "columnar")]
            columnar: self
                .columnar
                .iter()
                .map(|(name, staged)| Ok((name.clone(), staged.fork()?)))
                .collect::<Result<_, LiteError>>()?,
            kv: self.kv.clone(),
            #[cfg(feature = "vector")]
            vectors: self.vectors.clone(),
            truncates: self.truncates.clone(),
            #[cfg(feature = "graph")]
            graph: self.graph.clone(),
            #[cfg(feature = "spatial")]
            spatial: self.spatial.clone(),
            sparse: self.sparse.clone(),
        })
    }

    /// Return to `checkpoint`. A block that had staged nothing at the
    /// checkpoint drops its history write, and with it every guard it held.
    ///
    /// A history write only ends at a restore to a savepoint taken before it
    /// began. That restore releases every later savepoint, so a savepoint that
    /// holds candidates always finds the history write it copied.
    ///
    /// A candidate staged after the checkpoint drops, and its collection
    /// lease releases. The checkpoint stays usable for a later restore.
    pub(crate) fn restore(&mut self, checkpoint: &BlockCheckpoint) -> Result<(), LiteError> {
        #[cfg(feature = "columnar")]
        let columnar = checkpoint
            .columnar
            .iter()
            .map(|(name, staged)| Ok((name.clone(), staged.fork()?)))
            .collect::<Result<_, LiteError>>()?;
        match &checkpoint.history {
            Some(saved) => {
                if let Some(history) = &mut self.history {
                    history.restore(saved)?;
                }
            }
            None => {
                // Every write begins the history write, so this block holds
                // no candidate. The locks go in reverse order of taking.
                self.index_rows = None;
                #[cfg(feature = "vector")]
                {
                    self.vector_lease = None;
                }
                self.history = None;
                self.kv_order = None;
            }
        }
        self.valid_times = checkpoint.valid_times.clone();
        self.inferred_fields = checkpoint.inferred_fields.clone();
        self.strict = checkpoint.strict.clone();
        #[cfg(feature = "columnar")]
        {
            self.columnar = columnar;
        }
        self.kv = checkpoint.kv.clone();
        #[cfg(feature = "vector")]
        {
            self.vectors = checkpoint.vectors.clone();
        }
        self.truncates = checkpoint.truncates.clone();
        #[cfg(feature = "graph")]
        {
            self.graph = checkpoint.graph.clone();
        }
        #[cfg(feature = "spatial")]
        {
            self.spatial = checkpoint.spatial.clone();
        }
        self.sparse = checkpoint.sparse.clone();
        Ok(())
    }

    /// Record a truncate of `collection`. A later truncate widens the marker.
    /// A truncate that empties the R-tree entries drops every spatial write
    /// the block staged before it on `collection`. Every truncate drops the
    /// sparse writes the block staged before it on `collection`.
    pub(crate) fn mark_truncated(&mut self, collection: &str, marker: TruncateMarker) {
        #[cfg(feature = "spatial")]
        if marker.overlays != super::truncate::marker::Overlays::None {
            self.spatial.retain(|step| step.collection != collection);
        }
        self.sparse
            .retain(|staged| staged.step.collection() != collection);
        match self.truncates.get_mut(collection) {
            Some(existing) => existing.merge(marker),
            None => {
                self.truncates.insert(collection.to_owned(), marker);
            }
        }
    }
}

/// The shared staged state of one block.
#[derive(Default)]
pub(crate) struct TxnBlock {
    state: Arc<tokio::sync::Mutex<BlockState>>,
}

impl TxnBlock {
    /// The block's staged state. The block's statements run one after
    /// another, so a busy state means one statement reached it twice.
    pub(crate) fn state(&self) -> Result<MutexGuard<'_, BlockState>, LiteError> {
        self.state
            .try_lock()
            .map_err(|_| LiteError::from(TxnError::StageBusy))
    }

    /// [`Self::state`] for a statement that keeps it past this borrow.
    pub(crate) fn state_owned(&self) -> Result<OwnedMutexGuard<BlockState>, LiteError> {
        Arc::clone(&self.state)
            .try_lock_owned()
            .map_err(|_| LiteError::from(TxnError::StageBusy))
    }

    /// The KV write-order lock the block holds. `None` before its first write.
    pub(crate) fn write_order(&self) -> Result<Option<WriteOrderLease>, LiteError> {
        Ok(self.state()?.kv_order.clone())
    }

    /// The rows of `collection` the block's writes touched. `None` when the
    /// block wrote nothing to `collection`, so its published rows answer.
    pub(crate) fn candidate_rows(
        &self,
        collection: &str,
    ) -> Result<Option<CandidateRows>, LiteError> {
        Ok(self
            .state()?
            .history
            .as_ref()
            .and_then(|history| history.candidate_rows(collection))
            .map(CandidateRows::new))
    }

    /// The candidate image of row `id` of `collection`, as
    /// [`HistoryWrite::touched_document`] reads it.
    pub(crate) fn touched(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Option<LoroValue>>, LiteError> {
        Ok(self
            .state()?
            .history
            .as_ref()
            .and_then(|history| history.touched_document(collection, id)))
    }

    /// The current row of strict collection `collection` for primary key `pk`
    /// with the block's writes merged. `None` when the block never wrote
    /// `collection`; `Some(None)` when the row is absent or staged-deleted.
    pub(crate) async fn strict_point_row<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
        pk: &crate::engine::strict::key::StrictKey,
    ) -> Result<Option<Option<Vec<Value>>>, LiteError> {
        let state = self.state()?;
        match state.strict.get(collection) {
            Some(candidate) => candidate.point_row(storage, pk).await.map(Some),
            None => Ok(None),
        }
    }

    /// Every current row of strict collection `collection` with the block's
    /// writes merged, in storage key order. `None` when the block never
    /// wrote `collection`.
    pub(crate) async fn strict_rows<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
    ) -> Result<Option<Vec<Vec<Value>>>, LiteError> {
        let state = self.state()?;
        match state.strict.get(collection) {
            Some(candidate) => candidate.current_rows(storage).await.map(Some),
            None => Ok(None),
        }
    }

    /// Every current row of columnar-family collection `collection` in the
    /// block's candidate, in schema column order. `None` when the block never
    /// wrote `collection`.
    #[cfg(feature = "columnar")]
    pub(crate) async fn columnar_rows<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
    ) -> Result<Option<Vec<Vec<Value>>>, LiteError> {
        let state = self.state()?;
        match state.columnar.get(collection) {
            Some(staged) => staged
                .prepared
                .current_rows(storage, collection)
                .await
                .map(Some),
            None => Ok(None),
        }
    }
}

struct ActiveBlock {
    admission: AdmissionRef,
    block: Weak<TxnBlock>,
}

/// The open block of one engine, if any. Only the holder of the engine's
/// text mutation admission can open one, so at most one is open.
#[derive(Default)]
pub(crate) struct TxnRegistry {
    active: Mutex<Option<ActiveBlock>>,
}

impl TxnRegistry {
    /// Name `block` as the block that `permit` admits.
    pub(crate) fn open(&self, permit: &TextMutationPermit, block: &Arc<TxnBlock>) {
        *self.active.lock_or_recover() = Some(ActiveBlock {
            admission: permit.admission(),
            block: Arc::downgrade(block),
        });
    }

    /// Forget `block`. A registry that names another block keeps it.
    pub(crate) fn close(&self, block: &Arc<TxnBlock>) {
        let mut active = self.active.lock_or_recover();
        if active
            .as_ref()
            .is_some_and(|open| Weak::ptr_eq(&open.block, &Arc::downgrade(block)))
        {
            *active = None;
        }
    }

    /// The open block that `permit` admits. A write under any other
    /// admission runs on its own.
    pub(crate) fn block_for(&self, permit: &TextMutationPermit) -> Option<Arc<TxnBlock>> {
        self.active
            .lock_or_recover()
            .as_ref()
            .filter(|open| open.admission.admits(permit))
            .and_then(|open| open.block.upgrade())
    }
}
