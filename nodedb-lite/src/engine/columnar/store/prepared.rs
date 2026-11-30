// SPDX-License-Identifier: Apache-2.0
//! Private collection candidates and owned publication after durable source commits.

use std::sync::{Arc, Mutex};

use nodedb_columnar::mutation::MutationEngine;
use nodedb_types::Value;
use tokio::sync::OwnedMutexGuard;

use super::checked_insert::insert_rows;
use super::persist::state_ops;
use super::segments::columnar_err_to_lite;
use super::state::{CollectionState, ColumnarEngine};
use crate::engine::columnar::truncate::CandidateTruncate;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::{OwnedPreparedSource, PreparedSourcePublication};

#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::durable_queue::PreparedQueueBatch;

pub(crate) struct PreparedColumnarSource<S: StorageEngine> {
    pub(crate) storage: Arc<S>,
    pub(crate) writes: Vec<WriteOp>,
    pub(crate) publication: PreparedColumnarMutation,
    pub(crate) effects: Vec<ColumnarRowEffect>,
    pub(crate) schema: nodedb_types::columnar::ColumnarSchema,
    pub(crate) profile: nodedb_types::columnar::ColumnarProfile,
    pub(crate) registry: Arc<crate::engine::fts::critical::CriticalCommits>,
    pub(crate) lease: Arc<OwnedMutexGuard<()>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) queues: Vec<PreparedQueueBatch<S>>,
}

#[derive(Debug, Clone)]
pub(crate) struct ColumnarRowEffect {
    pub(crate) ordinal: i64,
    pub(crate) encoded_key: Vec<u8>,
    /// The row's key: the one key column's value, or a `Value::Array` of
    /// every key column in schema column order. Only the sync outbound
    /// reads it.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) pk: Value,
    pub(crate) values: Option<Vec<Value>>,
}

pub(crate) struct PreparedColumnarMutation {
    pub(super) effects: Vec<ColumnarRowEffect>,
    pub(in crate::engine::columnar) candidate: CollectionState,
    /// The truncate the candidate applied, `None` when it truncated
    /// nothing. Its effects are the rows written after the last truncate.
    pub(in crate::engine::columnar) truncated: Option<CandidateTruncate>,
    live: Arc<Mutex<CollectionState>>,
    _lease: Arc<OwnedMutexGuard<()>>,
    /// The write admission the mutation commits under. `None` for a commit no text admission covers.
    admission: Option<TextMutationPermit>,
    /// Bumps the collection's structural epoch inside `at_publish` when the
    /// commit performs compaction, purge, erasure, or schema alteration.
    structural_bump: Option<crate::storage::snapshot::StructuralEpochBump>,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    pub(in crate::engine::columnar) async fn preparation_lease(
        &self,
        collection: &str,
    ) -> Result<OwnedMutexGuard<()>, LiteError> {
        self.commits.check_available()?;
        let live = self.lookup(collection)?;
        let preparation = Arc::clone(&Self::lock_state(&live)?.preparation);
        let lease = tokio::select! {
            lease = preparation.lock_owned() => lease,
            error = self.commits.unavailable() => return Err(error),
        };
        self.commits.check_available()?;
        if !Arc::ptr_eq(&live, &self.lookup(collection)?) {
            return Err(LiteError::collection_not_found("columnar", collection));
        }
        Ok(lease)
    }

    pub(crate) async fn prepare_mutation(
        &self,
        collection: &str,
    ) -> Result<PreparedColumnarMutation, LiteError> {
        let lease = self.preparation_lease(collection).await?;
        let live = self.lookup(collection)?;
        let candidate = {
            let state = Self::lock_state(&live)?;
            let snapshot = state
                .mutation
                .export_snapshot(&[], &[])
                .map_err(columnar_err_to_lite)?;
            let (mut mutation, _, _) =
                MutationEngine::from_snapshot(snapshot).map_err(columnar_err_to_lite)?;
            mutation
                .memtable_mut()
                .set_flush_threshold(state.mutation.memtable().flush_threshold());
            CollectionState {
                mutation,
                preparation: Arc::clone(&state.preparation),
                profile: state.profile.clone(),
                bitemporal: state.bitemporal,
                segments: state.segments.clone(),
                next_blob_id: state.next_blob_id,
                dirty: false,
                memtable_epoch: state.memtable_epoch,
            }
        };
        Ok(PreparedColumnarMutation {
            effects: Vec::new(),
            candidate,
            truncated: None,
            live,
            _lease: Arc::new(lease),
            admission: None,
            structural_bump: None,
        })
    }

    /// [`Self::prepare_mutation`] that commits under `permit`, when one is given.
    pub(crate) async fn prepare_mutation_admitted(
        &self,
        collection: &str,
        permit: Option<&TextMutationPermit>,
    ) -> Result<PreparedColumnarMutation, LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        if let Some(permit) = permit {
            prepared.admit(permit);
        }
        Ok(prepared)
    }

    /// [`Self::insert_durable_batch_admitted`] with no admission, for tests that write a candidate directly.
    #[cfg(test)]
    pub(crate) async fn insert_durable_batch(
        &self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        check_duplicates: bool,
        if_absent: bool,
        system_from: SystemStamp<'_>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        self.insert_durable_batch_admitted(
            collection,
            rows,
            check_duplicates,
            if_absent,
            system_from,
            None,
        )
        .await
    }

    /// [`Self::insert_durable_batch`] that commits under `permit`, when one is given.
    #[cfg(test)]
    pub(crate) async fn insert_durable_batch_admitted(
        &self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        check_duplicates: bool,
        if_absent: bool,
        system_from: SystemStamp<'_>,
        permit: Option<&TextMutationPermit>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let mut prepared = self.prepare_mutation_admitted(collection, permit).await?;
        let written =
            prepared.insert_rows(collection, rows, check_duplicates, if_absent, system_from)?;
        self.commit_prepared(collection, prepared, &written).await?;
        Ok(written)
    }

    pub(crate) async fn commit_prepared(
        &self,
        collection: &str,
        prepared: PreparedColumnarMutation,
        rows: &[Vec<Value>],
    ) -> Result<(), LiteError> {
        self.commit_prepared_with_writes(collection, prepared, rows, Vec::new())
            .await
    }

    pub(super) async fn commit_prepared_with_writes(
        &self,
        collection: &str,
        prepared: PreparedColumnarMutation,
        rows: &[Vec<Value>],
        extra: Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let mut prepared = prepared;
        let admission = prepared.admission.take();
        let source = self
            .prepare_source_commit(collection, prepared, rows, extra)
            .await?;
        // An admitted mutation keeps its admission until the batch resolves and publishes its draws.
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: source.registry,
            writes: source.writes,
            publication: source.publication,
            #[cfg(not(target_arch = "wasm32"))]
            queues: source.queues,
            guards: vec![Box::new(source.lease)],
        }
        .execute_under(admission.as_ref())
        .await
    }

    pub(crate) async fn prepare_source_commit(
        &self,
        collection: &str,
        mut prepared: PreparedColumnarMutation,
        rows: &[Vec<Value>],
        mut extra: Vec<WriteOp>,
    ) -> Result<PreparedColumnarSource<S>, LiteError> {
        self.commits.check_available()?;
        if !Arc::ptr_eq(&prepared.live, &self.lookup(collection)?) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "columnar candidate for '{collection}' belongs to another collection owner"
                ),
            });
        }
        let mut writes = state_ops(collection, &prepared.candidate)?;
        writes.append(&mut extra);
        // The outbound entries join the batch that writes the rows.
        #[cfg(not(target_arch = "wasm32"))]
        let queues = self.prepare_outbound(collection, &prepared, rows).await?;
        #[cfg(target_arch = "wasm32")]
        let _ = rows;
        prepared.candidate.dirty = false;
        Ok(PreparedColumnarSource {
            storage: Arc::clone(&self.storage),
            writes,
            registry: Arc::clone(&self.commits),
            lease: prepared.retain_lease(),
            effects: std::mem::take(&mut prepared.effects),
            schema: prepared.candidate.mutation.schema().clone(),
            profile: prepared.candidate.profile.clone(),
            publication: prepared,
            #[cfg(not(target_arch = "wasm32"))]
            queues,
        })
    }
}

impl PreparedColumnarMutation {
    /// A private copy of this candidate, for a transaction savepoint.
    ///
    /// The copy shares the collection's preparation lease, so the lease
    /// holds while any copy lives.
    pub(crate) fn fork(&self) -> Result<Self, LiteError> {
        let state = &self.candidate;
        let snapshot = state
            .mutation
            .export_snapshot(&[], &[])
            .map_err(columnar_err_to_lite)?;
        let (mut mutation, _, _) =
            MutationEngine::from_snapshot(snapshot).map_err(columnar_err_to_lite)?;
        mutation
            .memtable_mut()
            .set_flush_threshold(state.mutation.memtable().flush_threshold());
        Ok(Self {
            effects: self.effects.clone(),
            candidate: CollectionState {
                mutation,
                preparation: Arc::clone(&state.preparation),
                profile: state.profile.clone(),
                bitemporal: state.bitemporal,
                segments: state.segments.clone(),
                next_blob_id: state.next_blob_id,
                dirty: state.dirty,
                memtable_epoch: state.memtable_epoch,
            },
            truncated: self.truncated,
            live: Arc::clone(&self.live),
            _lease: Arc::clone(&self._lease),
            admission: self.admission.clone(),
            structural_bump: self.structural_bump.clone(),
        })
    }

    pub(super) fn set_structural_bump(
        &mut self,
        bump: crate::storage::snapshot::StructuralEpochBump,
    ) {
        self.structural_bump = Some(bump);
    }

    /// Commit this candidate under `permit`. The commit task holds the
    /// admission until the batch resolves, and the batch publishes every
    /// ordinal drawn under it so far.
    pub(crate) fn admit(&mut self, permit: &TextMutationPermit) {
        self.admission = Some(permit.clone());
    }

    /// Drop every derived row effect this candidate staged.
    pub(crate) fn discard_effects(&mut self) {
        self.effects.clear();
    }

    /// Every derived row effect this candidate staged, in staging order.
    pub(crate) fn effects(&self) -> &[ColumnarRowEffect] {
        &self.effects
    }

    pub(crate) fn retain_lease(&self) -> Arc<OwnedMutexGuard<()>> {
        Arc::clone(&self._lease)
    }

    pub(crate) fn source_writes(&self, collection: &str) -> Result<Vec<WriteOp>, LiteError> {
        state_ops(collection, &self.candidate)
    }

    pub(crate) fn insert_rows(
        &mut self,
        collection: &str,
        rows: Vec<Vec<Value>>,
        check_duplicates: bool,
        if_absent: bool,
        system_from: SystemStamp<'_>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let (rows, effects) = insert_rows(
            &mut self.candidate,
            collection,
            rows,
            check_duplicates,
            if_absent,
            system_from,
        )?;
        self.effects.extend(effects);
        Ok(rows)
    }
}

impl PreparedSourcePublication for PreparedColumnarMutation {
    /// The replaced live state, the effects and the lease drop after the gate.
    fn expose(self, commit: CommitId) -> PublishNotes {
        let Self {
            effects,
            mut candidate,
            truncated: _,
            live,
            _lease: lease,
            admission,
            structural_bump,
        } = self;
        candidate.dirty = false;
        let replaced = {
            let mut live = match live.lock() {
                Ok(live) => live,
                Err(poisoned) => poisoned.into_inner(),
            };
            std::mem::replace(&mut *live, candidate)
        };
        let mut notes = PublishNotes::new();
        if let Some(bump) = structural_bump {
            notes.extend(bump.expose(commit));
        }
        notes.defer_drop((replaced, effects, lease, admission));
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
