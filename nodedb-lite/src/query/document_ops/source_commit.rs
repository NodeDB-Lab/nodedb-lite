// SPDX-License-Identifier: Apache-2.0

//! Owned durable source publication, independent of caller cancellation.

#[cfg(feature = "sql")]
use std::sync::{Arc, Mutex};

#[cfg(feature = "sql")]
use nodedb_mem::ScopedMemory;
#[cfg(feature = "sql")]
use nodedb_types::Namespace;
#[cfg(feature = "sql")]
use tokio::sync::OwnedRwLockReadGuard;

#[cfg(feature = "sql")]
use crate::engine::crdt::CrdtEngine;
#[cfg(feature = "sql")]
use crate::engine::crdt::engine::{BoundPreparedCrdtCommit, PreparedCrdtCommit};
#[cfg(feature = "sql")]
use crate::engine::fts::FtsState;
#[cfg(feature = "sql")]
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(all(feature = "sql", feature = "graph"))]
use crate::engine::graph::checkpoint::is_edge_collection;
#[cfg(feature = "sql")]
use crate::error::LiteError;
#[cfg(feature = "sql")]
use crate::nodedb::LockExt;
#[cfg(feature = "sql")]
use crate::query::text_index::PreparedDerivedPublication;
#[cfg(feature = "sql")]
use crate::storage::engine::{StorageEngine, WriteOp};
#[cfg(feature = "sql")]
use crate::storage::source_commit::{AnyPublication, PreparedSourcePublication};
#[cfg(feature = "sql")]
use crate::storage::source_receipt::{SourceOutcome, SourceReceipt};

#[path = "source_commit_hook.rs"]
mod hook;
pub(crate) use hook::{SourceCommitFinalizer, expose_at_empty_commit};
#[cfg(feature = "sql")]
use hook::{SourceHook, SourceHookParts};

/// Every payload and lock needed from storage handoff through publication.
#[cfg(feature = "sql")]
pub(crate) struct OwnedSourceCommit<S: StorageEngine, P: PreparedSourcePublication = ()> {
    pub(crate) storage: Arc<S>,
    pub(crate) publication: Option<P>,
    pub(crate) retained_guards: Vec<Box<dyn Send>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) native_queues: Vec<crate::storage::prepared_outbound::PreparedOutboundBatch<S>>,
    pub(crate) crdt: Arc<Mutex<CrdtEngine>>,
    pub(crate) fts: Arc<FtsState>,
    pub(crate) indexes: Arc<crate::index::IndexCatalog>,
    pub(crate) sparse: Arc<crate::engine::sparse_vector::SparseVectorState>,
    pub(crate) units: Vec<PreparedCrdtCommit>,
    /// Use the owning query engine's CRDT scope when no native candidate supplies one.
    pub(crate) prerequisite_memory: Option<ScopedMemory>,
    pub(crate) derived: Vec<PreparedDerivedPublication<S>>,
    pub(crate) writes: Vec<WriteOp>,
    pub(crate) permit: TextMutationPermit,
    pub(crate) guards: Vec<OwnedRwLockReadGuard<()>>,
    pub(crate) finalizer: Option<Box<dyn SourceCommitFinalizer>>,
}

#[cfg(feature = "sql")]
impl<S: StorageEngine> OwnedSourceCommit<S> {
    /// Attach another prepared source to the same receipt and publication lifetime.
    pub(crate) fn with_publication<P: PreparedSourcePublication>(
        self,
        publication: P,
    ) -> OwnedSourceCommit<S, P> {
        OwnedSourceCommit {
            storage: self.storage,
            publication: Some(publication),
            retained_guards: self.retained_guards,
            #[cfg(not(target_arch = "wasm32"))]
            native_queues: self.native_queues,
            crdt: self.crdt,
            fts: self.fts,
            indexes: self.indexes,
            sparse: self.sparse,
            units: self.units,
            prerequisite_memory: self.prerequisite_memory,
            derived: self.derived,
            writes: self.writes,
            permit: self.permit,
            guards: self.guards,
            finalizer: self.finalizer,
        }
    }

    /// Fold another prepared source of the same owners into this commit.
    ///
    /// Both sources then persist in one batch under one receipt and publish together.
    pub(crate) fn absorb(&mut self, other: OwnedSourceCommit<S>) -> Result<(), LiteError> {
        self.merge_parts(other).map(drop)
    }
}

#[cfg(feature = "sql")]
impl<S: StorageEngine> OwnedSourceCommit<S, Vec<AnyPublication>> {
    /// Fold a prepared source with a publication of any type into this commit.
    ///
    /// Its publication joins this commit's list. Both sources persist in one
    /// batch under one receipt. Publications publish in the order they joined.
    pub(crate) fn absorb_source<Q: PreparedSourcePublication>(
        &mut self,
        other: OwnedSourceCommit<S, Q>,
    ) -> Result<(), LiteError> {
        if let Some(publication) = self.merge_parts(other)? {
            self.publication
                .get_or_insert_with(Vec::new)
                .push(AnyPublication::new(publication));
        }
        Ok(())
    }
}

#[cfg(feature = "sql")]
impl<S: StorageEngine, P: PreparedSourcePublication> OwnedSourceCommit<S, P> {
    /// Resolve `next` with this commit's batch, after any finalizer it holds.
    pub(crate) fn chain_finalizer(&mut self, next: Box<dyn SourceCommitFinalizer>) {
        let finalizer: Box<dyn SourceCommitFinalizer> = match self.finalizer.take() {
            Some(first) => Box::new(vec![first, next]),
            None => next,
        };
        self.finalizer = Some(finalizer);
    }

    /// Move every part of `other` but its publication into this commit.
    /// Returns that publication.
    ///
    /// Finalizers chain: each commits, abandons or aborts in the order it joined.
    fn merge_parts<Q: PreparedSourcePublication>(
        &mut self,
        other: OwnedSourceCommit<S, Q>,
    ) -> Result<Option<Q>, LiteError> {
        if !Arc::ptr_eq(&self.storage, &other.storage)
            || !Arc::ptr_eq(&self.crdt, &other.crdt)
            || !Arc::ptr_eq(&self.fts, &other.fts)
            || !Arc::ptr_eq(&self.indexes, &other.indexes)
            || !Arc::ptr_eq(&self.sparse, &other.sparse)
        {
            return Err(LiteError::BadRequest {
                detail: "a merged source commit belongs to another engine. Commit each engine's sources separately".into(),
            });
        }
        self.retained_guards.extend(other.retained_guards);
        #[cfg(not(target_arch = "wasm32"))]
        self.native_queues.extend(other.native_queues);
        self.units.extend(other.units);
        if self.prerequisite_memory.is_none() {
            self.prerequisite_memory = other.prerequisite_memory;
        }
        self.derived.extend(other.derived);
        self.writes.extend(other.writes);
        self.guards.extend(other.guards);
        self.finalizer = match (self.finalizer.take(), other.finalizer) {
            (Some(first), Some(second)) => {
                let chain: Box<dyn SourceCommitFinalizer> = Box::new(vec![first, second]);
                Some(chain)
            }
            (first, second) => first.or(second),
        };
        Ok(other.publication)
    }
}

#[cfg(feature = "sql")]
impl<S: StorageEngine, P: PreparedSourcePublication> OwnedSourceCommit<S, P> {
    /// Hand off only after all fallible preparation finishes.
    pub(crate) async fn execute(mut self) -> Result<(), LiteError> {
        let registration = match self.fts.commits.register() {
            Ok(registration) => registration,
            Err(error) => return Err(self.abort(error)),
        };
        let candidates = std::mem::take(&mut self.units);
        #[cfg(feature = "graph")]
        let edge_units = candidates
            .iter()
            .any(|candidate| is_edge_collection(candidate.unit().collection()));
        let mut units: Vec<BoundPreparedCrdtCommit> = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            match candidate.bind(Arc::clone(&self.crdt)) {
                Ok(bound) => units.push(bound),
                Err(error) => return Err(self.abort(error.0)),
            }
        }
        let captured = (|| -> Result<_, LiteError> {
            let (crdt, durability) = CrdtEngine::lock_source_durability(
                &self.crdt,
                &units,
                self.prerequisite_memory.as_ref(),
            )?;
            let Some(durability) = durability else {
                drop(crdt);
                return Ok(None);
            };
            let prerequisite_collections = durability.prerequisite_collections();
            // Native writes update document indexes under this same CRDT lock.
            let index_flush = self
                .indexes
                .stage_document_prerequisites(prerequisite_collections, &mut self.writes);
            self.writes.extend(
                self.sparse
                    .manager
                    .lock_or_recover()
                    .stage_source_checkpoint(prerequisite_collections)?,
            );
            for write in durability.state_writes() {
                crate::nodedb::append_crdt_state_write(&mut self.writes, write);
            }
            for key in durability.retired_pending_keys() {
                self.writes.push(WriteOp::Delete {
                    ns: Namespace::Crdt,
                    key: key.clone(),
                });
            }
            for (key, value) in durability.serialized_pending() {
                self.writes.push(WriteOp::Put {
                    ns: Namespace::Crdt,
                    key: key.clone(),
                    value: value.clone(),
                });
            }
            crate::nodedb::append_incremental_crdt_queue_metadata(
                &mut self.writes,
                durability.max_mutation_id(),
            );
            drop(crdt);
            Ok(Some((durability, index_flush)))
        })();
        let captured = match captured {
            Ok(captured) => captured,
            Err(error) => return Err(self.abort(error)),
        };
        // A batch that persists edge rows leaves the stored CSR checkpoints behind them.
        #[cfg(feature = "graph")]
        {
            let edge_prerequisites = captured.as_ref().is_some_and(|(durability, _)| {
                let mut names = durability.prerequisite_collections().iter();
                names.any(|name| is_edge_collection(name))
            });
            if edge_units || edge_prerequisites {
                match crate::engine::graph::checkpoint::incomplete_op() {
                    Ok(op) => self.writes.push(op),
                    Err(error) => return Err(self.abort(error)),
                }
            }
        }
        // Candidates replace their live collections. Shared prerequisites exclude every candidate.
        for unit in &units {
            if let Some(write) = unit.state_write() {
                crate::nodedb::append_crdt_state_write(&mut self.writes, write);
            }
        }
        for derived in &mut self.derived {
            self.writes.extend(derived.take_writes());
        }
        #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
        let mut outbound = {
            let contributions = self
                .derived
                .iter_mut()
                .filter_map(PreparedDerivedPublication::take_outbound)
                .collect();
            match crate::sync::outbound::fts::FtsPreparedBatch::bind(contributions).await {
                Ok(participant) => participant,
                Err(error) => return Err(self.abort(error)),
            }
        };
        #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
        if let Some(participant) = &mut outbound {
            self.writes.extend(participant.take_writes());
        }
        #[cfg(not(target_arch = "wasm32"))]
        for queue in &mut self.native_queues {
            self.writes.extend(queue.take_writes());
        }
        let receipt = match SourceReceipt::prepare(&*self.storage, &self.fts.commits).await {
            Ok(receipt) => receipt,
            Err(error) => return Err(self.abort(error)),
        };
        self.writes.push(receipt.write());
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _registration = registration;
            #[cfg(not(target_arch = "wasm32"))]
            for queue in &mut self.native_queues {
                queue.before_io();
            }
            #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
            if let Some(participant) = &mut outbound {
                participant.before_io();
            }
            let mut hook = SourceHook::new(SourceHookParts {
                publication: self.publication.take(),
                units,
                durability: captured,
                indexes: Arc::clone(&self.indexes),
                derived: std::mem::take(&mut self.derived),
                finalizer: self.finalizer.take(),
                draws: Arc::clone(self.permit.draws()),
            });
            let outcome = receipt
                .persist_published(&*self.storage, &self.writes, &mut hook)
                .await;
            let committed = match outcome {
                SourceOutcome::Committed => {
                    std::mem::take(&mut hook.notes).handle();
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in self.native_queues.drain(..) {
                        queue.publish();
                    }
                    #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
                    if let Some(participant) = outbound.take() {
                        participant.publish();
                    }
                    Ok(())
                }
                SourceOutcome::Absent(error) => {
                    #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
                    if let Some(participant) = outbound.take() {
                        participant.abort();
                    }
                    let error = self.abort(error);
                    Err(hook.abort(error))
                }
                SourceOutcome::Unknown(error) => {
                    self.fts.commits.fence(error.to_string());
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in &mut self.native_queues {
                        queue.fence_unknown();
                    }
                    #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
                    if let Some(participant) = &mut outbound {
                        participant.fence_unknown();
                    }
                    let _ = send.send(Err(error));
                    self.fts.commits.closed().await;
                    hook.publication.take().abandon();
                    #[cfg(not(target_arch = "wasm32"))]
                    for queue in self.native_queues.drain(..) {
                        queue.abandon();
                    }
                    if let Some(finalizer) = hook.finalizer.take() {
                        finalizer.abandon();
                    }
                    #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
                    if let Some(participant) = outbound.take() {
                        participant.abandon();
                    }
                    receipt.resolved();
                    drop(hook);
                    drop(self);
                    return;
                }
            };
            receipt.resolved();
            drop(std::mem::take(&mut hook.leases));
            let _ = send.send(committed);
            drop(hook);
            drop(self.units);
            drop(self.guards);
            drop(self.retained_guards);
            drop(self.permit);
        });
        receive.await.map_err(|_| LiteError::Storage {
            detail: "source commit task ended without its result. Close and reopen the database before writing".into(),
        })?
    }

    fn abort(&mut self, error: LiteError) -> LiteError {
        #[cfg(not(target_arch = "wasm32"))]
        for queue in self.native_queues.drain(..) {
            queue.abort();
        }
        let error = match self.publication.take() {
            Some(publication) => publication.abort(error),
            None => error,
        };
        match self.finalizer.take() {
            Some(finalizer) => finalizer.abort(error),
            None => error,
        }
    }
}

/// Commit the native columnar candidate and its exact derived effects through one receipt.
#[cfg(all(feature = "sql", feature = "columnar"))]
pub(crate) async fn commit_prepared_columnar<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    prepared: crate::engine::columnar::store::PreparedColumnarMutation,
    written_rows: &[Vec<nodedb_types::Value>],
    _changes: &[(String, Option<nodedb_types::Value>)],
) -> Result<(), LiteError> {
    let ddl = Arc::clone(&engine.indexes.durable_ddl).read_owned().await;
    prepare_columnar_commit(
        engine,
        permit,
        collection,
        prepared,
        written_rows,
        vec![ddl],
    )
    .await?
    .execute()
    .await
}

/// The owned commit of a native columnar candidate and its derived effects.
///
/// `guards` hold until publication. A transaction block passes none, since
/// it holds the DDL guard from its first write to its end.
#[cfg(all(feature = "sql", feature = "columnar"))]
pub(crate) async fn prepare_columnar_commit<S: StorageEngine>(
    engine: &crate::query::engine::LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    prepared: crate::engine::columnar::store::PreparedColumnarMutation,
    written_rows: &[Vec<nodedb_types::Value>],
    guards: Vec<OwnedRwLockReadGuard<()>>,
) -> Result<OwnedSourceCommit<S, crate::engine::columnar::store::PreparedColumnarMutation>, LiteError>
{
    let source = engine
        .columnar
        .prepare_source_commit(collection, prepared, written_rows, Vec::new())
        .await?;
    if !Arc::ptr_eq(&source.storage, &engine.storage)
        || !Arc::ptr_eq(&source.registry, &engine.fts_state.commits)
    {
        return Err(LiteError::BadRequest {
            detail: format!("columnar source '{collection}' belongs to another query owner"),
        });
    }
    let derived = crate::query::text_index::prepare_columnar_derived_publication(
        engine,
        collection,
        &source.schema,
        &source.profile,
        &source.effects,
    )
    .await?;
    Ok(OwnedSourceCommit {
        storage: source.storage,
        publication: Some(source.publication),
        retained_guards: vec![Box::new(source.lease)],
        #[cfg(not(target_arch = "wasm32"))]
        native_queues: source
            .queues
            .into_iter()
            .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native)
            .collect(),
        crdt: Arc::clone(&engine.crdt),
        fts: Arc::clone(&engine.fts_state),
        indexes: Arc::clone(&engine.indexes),
        sparse: Arc::clone(&engine.sparse_state),
        units: Vec::new(),
        prerequisite_memory: Some(ScopedMemory::new(
            Arc::clone(&engine.governor),
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Crdt,
        )),
        derived: vec![derived],
        writes: source.writes,
        permit: permit.clone(),
        guards,
        finalizer: None,
    })
}

#[cfg(all(test, not(target_arch = "wasm32"), feature = "fts"))]
#[path = "source_commit_durability_tests.rs"]
mod durability_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "source_queue_io_tests.rs"]
mod queue_io_tests;

#[cfg(all(test, not(target_arch = "wasm32"), feature = "fts"))]
#[path = "source_fts_tests.rs"]
mod fts_tests;

#[cfg(all(
    test,
    not(target_arch = "wasm32"),
    feature = "columnar",
    feature = "sql"
))]
#[path = "source_commit_columnar_tests.rs"]
mod columnar_tests;

#[cfg(all(test, not(target_arch = "wasm32"), feature = "sql"))]
#[path = "source_commit_lifecycle_tests.rs"]
mod lifecycle_tests;
