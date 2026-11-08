// SPDX-License-Identifier: Apache-2.0

//! Owned durable source publication, independent of caller cancellation.

use std::sync::{Arc, Mutex};

use nodedb_types::Namespace;
use tokio::sync::OwnedRwLockReadGuard;

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::{
    BoundPreparedCrdtCommit, PreparedCrdtCommit, PublishedCrdtLease,
};
use crate::engine::fts::FtsState;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::text_index::PreparedDerivedPublication;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Owned secondary state that resolves with the source batch.
pub(crate) trait SourceCommitFinalizer: Send + 'static {
    /// Accept prepared secondary changes after source publication.
    fn commit(self: Box<Self>);
    /// Release provisional undo ownership without accepting uncertain changes.
    fn abandon(self: Box<Self>);
    /// Restore provisional secondary changes after a definitely absent batch.
    fn abort(self: Box<Self>, error: LiteError) -> LiteError;
}

/// Every payload and lock needed from storage handoff through publication.
pub(crate) struct OwnedSourceCommit<S: StorageEngine> {
    pub(crate) storage: Arc<S>,
    pub(crate) crdt: Arc<Mutex<CrdtEngine>>,
    pub(crate) fts: Arc<FtsState>,
    pub(crate) indexes: Arc<crate::index::IndexCatalog>,
    pub(crate) sparse: Arc<crate::engine::sparse_vector::SparseVectorState>,
    pub(crate) units: Vec<PreparedCrdtCommit>,
    pub(crate) derived: Vec<PreparedDerivedPublication<S>>,
    pub(crate) writes: Vec<WriteOp>,
    pub(crate) permit: TextMutationPermit,
    pub(crate) guards: Vec<OwnedRwLockReadGuard<()>>,
    pub(crate) finalizer: Option<Box<dyn SourceCommitFinalizer>>,
}

impl<S: StorageEngine> OwnedSourceCommit<S> {
    /// Hand off only after all fallible preparation finishes.
    pub(crate) async fn execute(mut self) -> Result<(), LiteError> {
        let registration = match self.fts.commits.register() {
            Ok(registration) => registration,
            Err(error) => return Err(self.abort(error)),
        };
        let candidates = std::mem::take(&mut self.units);
        let mut units: Vec<BoundPreparedCrdtCommit> = Vec::with_capacity(candidates.len());
        for candidate in candidates {
            match candidate.bind(Arc::clone(&self.crdt)) {
                Ok(bound) => units.push(bound),
                Err(error) => return Err(self.abort(error.0)),
            }
        }
        let captured = (|| -> Result<_, LiteError> {
            let crdt = self.crdt.lock_or_recover();
            let durability = crdt.plan_prepared_durability(&units)?;
            let Some(durability) = durability else {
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
            Ok(Some((durability, index_flush)))
        })();
        let mut captured = match captured {
            Ok(captured) => captured,
            Err(error) => return Err(self.abort(error)),
        };
        // Candidates replace their live collections. Shared prerequisites exclude every candidate.
        for unit in &units {
            if let Some(write) = unit.state_write() {
                crate::nodedb::append_crdt_state_write(&mut self.writes, write);
            }
        }
        for derived in &mut self.derived {
            self.writes.extend(derived.take_writes());
        }
        #[cfg(not(target_arch = "wasm32"))]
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
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(participant) = &mut outbound {
            self.writes.extend(participant.take_writes());
        }
        let key = b"source_commit_receipt".to_vec();
        let prior = match self.storage.get(Namespace::Meta, &key).await {
            Ok(prior) => prior,
            Err(error) => return Err(self.abort(error)),
        };
        let receipt = loop {
            let candidate = nodedb_types::id_gen::uuid_v7().into_bytes();
            if prior.as_ref() != Some(&candidate) {
                break candidate;
            }
        };
        self.writes.push(WriteOp::Put {
            ns: Namespace::Meta,
            key: key.clone(),
            value: receipt.clone(),
        });
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _registration = registration;
            #[cfg(not(target_arch = "wasm32"))]
            if let Some(participant) = &mut outbound {
                participant.before_io();
            }
            let result = self.storage.batch_write(&self.writes).await;
            let committed = match result {
                Ok(()) => Ok(()),
                Err(error) => match self.storage.get(Namespace::Meta, &key).await {
                    Ok(Some(actual)) if actual == receipt => Ok(()),
                    Ok(actual) if actual == prior => Err(error),
                    outcome => {
                        let detail = format!(
                            "source commit receipt {key:?} is unresolved after {error}: {outcome:?}. Close and reopen the database before writing"
                        );
                        self.fts.commits.fence(detail.clone());
                        #[cfg(not(target_arch = "wasm32"))]
                        if let Some(participant) = &mut outbound {
                            participant.fence_unknown();
                        }
                        let _ = send.send(Err(LiteError::Storage { detail }));
                        // Keep the exact candidate and admission until shutdown fences this handle.
                        self.fts.commits.closed().await;
                        // The fenced handle is closing. Disarm provisional undo without
                        // changing uncertain durable state or publishing the native candidate.
                        if let Some(finalizer) = self.finalizer.take() {
                            finalizer.abandon();
                        }
                        #[cfg(not(target_arch = "wasm32"))]
                        if let Some(participant) = outbound.take() {
                            participant.abandon();
                        }
                        drop(units);
                        drop(self);
                        return;
                    }
                },
            };
            let mut publications: Vec<PublishedCrdtLease> = Vec::new();
            if committed.is_ok() {
                for unit in units.drain(..) {
                    publications.push(unit.publish());
                }
                if let Some((durability, index_flush)) = captured.take() {
                    durability.publish();
                    self.indexes.mark_flushed(index_flush);
                }
                for derived in self.derived.drain(..) {
                    derived.publish();
                }
            }
            let committed = match committed {
                Ok(()) => {
                    if let Some(finalizer) = self.finalizer.take() {
                        finalizer.commit();
                    }
                    #[cfg(not(target_arch = "wasm32"))]
                    if let Some(participant) = outbound.take() {
                        participant.publish();
                    }
                    Ok(())
                }
                Err(error) => {
                    #[cfg(not(target_arch = "wasm32"))]
                    if let Some(participant) = outbound.take() {
                        participant.abort();
                    }
                    Err(self.abort(error))
                }
            };
            drop(publications);
            let _ = send.send(committed);
            drop(units);
            drop(self.units);
            drop(self.derived);
            drop(self.guards);
            drop(self.permit);
        });
        receive.await.map_err(|_| LiteError::Storage {
            detail: "source commit task ended without its result. Close and reopen the database before writing".into(),
        })?
    }

    fn abort(&mut self, error: LiteError) -> LiteError {
        match self.finalizer.take() {
            Some(finalizer) => finalizer.abort(error),
            None => error,
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "source_commit_durability_tests.rs"]
mod durability_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "source_queue_io_tests.rs"]
mod queue_io_tests;

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "source_fts_tests.rs"]
mod fts_tests;
