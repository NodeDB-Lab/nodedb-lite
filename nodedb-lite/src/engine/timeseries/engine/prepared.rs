//! Private native source preparation and receipt-proven publication.

use super::TimeseriesEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::durable_queue::PreparedQueueBatch;
use crate::{
    engine::fts::{coordinator::TextMutationPermit, critical::CriticalCommits},
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::StorageEngine,
        publish_hook::CommitId,
        publish_notes::PublishNotes,
        snapshot::{SnapshotCore, StructuralEpochBump},
        source_commit::{OwnedPreparedSource, PreparedSourcePublication},
    },
};
use std::sync::{Arc, Mutex};
use tokio::sync::OwnedMutexGuard;

pub(crate) struct PreparedTimeseriesMutation {
    pub(crate) candidate: TimeseriesEngine,
    live: Arc<Mutex<TimeseriesEngine>>,
    _lease: OwnedMutexGuard<()>,
    structural_bumps: Vec<StructuralEpochBump>,
}

impl PreparedTimeseriesMutation {
    pub(crate) async fn prepare(
        live: Arc<Mutex<TimeseriesEngine>>,
        commits: &Arc<CriticalCommits>,
    ) -> Result<Self, LiteError> {
        commits.check_writable("timeseries write")?;
        let preparation = live.lock_or_recover().preparation();
        let lease = tokio::select! {
            lease = preparation.lock_owned() => lease,
            error = commits.unavailable() => return Err(error),
        };
        commits.check_available()?;
        let candidate = live.lock_or_recover().candidate()?;
        Ok(Self {
            candidate,
            live,
            _lease: lease,
            structural_bumps: Vec::new(),
        })
    }

    pub(crate) fn bump_structural(
        &mut self,
        snapshots: &Arc<SnapshotCore>,
        collection: impl Into<String>,
    ) {
        self.structural_bumps
            .push(StructuralEpochBump::new(snapshots, collection));
    }

    /// Commit the candidate with its source checkpoint.
    ///
    /// Under `permit`, the commit task holds the caller's write admission
    /// until the batch resolves. `None` serves a write no text admission covers.
    pub(crate) async fn commit<S: StorageEngine>(
        mut self,
        storage: Arc<S>,
        registry: Arc<CriticalCommits>,
        #[cfg(not(target_arch = "wasm32"))] queues: Vec<PreparedQueueBatch<S>>,
        governor: Arc<nodedb_mem::MemoryGovernor>,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        registry.check_available()?;
        let writes = self.source_writes(governor)?;
        OwnedPreparedSource {
            storage,
            registry,
            writes,
            publication: self,
            #[cfg(not(target_arch = "wasm32"))]
            queues,
            guards: Vec::new(),
        }
        .execute_under(permit)
        .await
    }

    pub(crate) fn source_writes(
        &mut self,
        governor: Arc<nodedb_mem::MemoryGovernor>,
    ) -> Result<Vec<crate::storage::engine::WriteOp>, LiteError> {
        let write = self.candidate.checkpoint_write()?;
        let encoded_bytes = match &write {
            crate::storage::engine::WriteOp::Put { value, .. } => value.len(),
            _ => 0,
        };
        self.candidate
            .reserve_source_memory(governor, encoded_bytes)?;
        Ok(vec![write])
    }
}

impl PreparedSourcePublication for PreparedTimeseriesMutation {
    /// The replaced live engine, previous published snapshot, and lease drop after the gate.
    fn expose(self, commit: CommitId) -> PublishNotes {
        let Self {
            mut candidate,
            live,
            _lease: lease,
            structural_bumps,
        } = self;
        let (replaced, old_published) = {
            let mut live = live.lock_or_recover();
            candidate.battery_state = live.battery_state;
            candidate.published = Arc::clone(&live.published);
            let old_published = candidate.swap_published();
            let replaced = std::mem::replace(&mut *live, candidate);
            (replaced, old_published)
        };
        let mut notes = PublishNotes::new();
        for bump in structural_bumps {
            notes.extend(bump.expose(commit));
        }
        notes.defer_drop((replaced, old_published, lease));
        notes
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}
