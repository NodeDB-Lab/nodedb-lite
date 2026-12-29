// SPDX-License-Identifier: Apache-2.0

//! The in-memory side of an owned source commit, run at the storage publication point.

use std::sync::Arc;

#[cfg(feature = "sql")]
use crate::engine::crdt::engine::{
    BoundPreparedCrdtCommit, PreparedCrdtDurability, PublishedCrdtLease,
};
use crate::error::LiteError;
#[cfg(feature = "sql")]
use crate::index::IndexCatalog;
#[cfg(feature = "sql")]
use crate::index::store::IndexFlush;
#[cfg(feature = "sql")]
use crate::query::text_index::PreparedDerivedPublication;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::{CommitId, PublishHook};
use crate::storage::publish_notes::PublishNotes;
use crate::storage::snapshot::OrdinalDraws;
#[cfg(feature = "sql")]
use crate::storage::source_commit::PreparedSourcePublication;

/// Owned secondary state that resolves with the source batch.
///
/// `apply` runs once the batch is durable, before the reader gate is taken.
/// `expose` runs with the reader gate held for write, under the rules of
/// [`PreparedSourcePublication::expose`].
pub(crate) trait SourceCommitFinalizer: Send + 'static {
    /// Stage work that stays invisible until [`Self::expose`]. The reader gate is free.
    fn apply(&mut self, _commit: CommitId) {}
    /// Accept prepared secondary changes after source publication.
    fn expose(self: Box<Self>, commit: CommitId) -> PublishNotes;
    /// Release provisional undo ownership without accepting uncertain changes.
    fn abandon(self: Box<Self>);
    /// Restore provisional secondary changes after a definitely absent batch.
    fn abort(self: Box<Self>, error: LiteError) -> LiteError;
}

/// A chain of finalizers that resolve with one source batch.
impl SourceCommitFinalizer for Vec<Box<dyn SourceCommitFinalizer>> {
    fn apply(&mut self, commit: CommitId) {
        for finalizer in self {
            finalizer.apply(commit);
        }
    }
    fn expose(self: Box<Self>, commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        for finalizer in *self {
            notes.extend(finalizer.expose(commit));
        }
        notes
    }
    fn abandon(self: Box<Self>) {
        for finalizer in *self {
            finalizer.abandon();
        }
    }
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        (*self)
            .into_iter()
            .fold(error, |error, finalizer| finalizer.abort(error))
    }
}

/// Every in-memory publication of one owned source commit.
///
/// `at_publish` exposes them in this order: the prepared source, the CRDT
/// units, the CRDT durability with its index flush, the derived state, then
/// the finalizer.
#[cfg(feature = "sql")]
pub(super) struct SourceHook<S: StorageEngine, P: PreparedSourcePublication> {
    pub(super) publication: Option<P>,
    pub(super) units: Vec<BoundPreparedCrdtCommit>,
    pub(super) durability: Option<(PreparedCrdtDurability, IndexFlush)>,
    pub(super) indexes: Arc<IndexCatalog>,
    pub(super) derived: Vec<PreparedDerivedPublication<S>>,
    pub(super) finalizer: Option<Box<dyn SourceCommitFinalizer>>,
    /// Exclude source content until every derived publication and finalizer finishes.
    /// The executor drops them after the receipt resolves.
    pub(super) leases: Vec<PublishedCrdtLease>,
    /// Logs, fences and replaced state the exposed publications defer.
    pub(super) notes: PublishNotes,
    /// The ordinals the commit's admission drew. They publish with the commit.
    draws: Arc<OrdinalDraws>,
    ran: bool,
}

/// The parts a [`SourceHook`] publishes.
#[cfg(feature = "sql")]
pub(super) struct SourceHookParts<S: StorageEngine, P: PreparedSourcePublication> {
    pub(super) publication: Option<P>,
    pub(super) units: Vec<BoundPreparedCrdtCommit>,
    pub(super) durability: Option<(PreparedCrdtDurability, IndexFlush)>,
    pub(super) indexes: Arc<IndexCatalog>,
    pub(super) derived: Vec<PreparedDerivedPublication<S>>,
    pub(super) finalizer: Option<Box<dyn SourceCommitFinalizer>>,
    pub(super) draws: Arc<OrdinalDraws>,
}

#[cfg(feature = "sql")]
impl<S: StorageEngine, P: PreparedSourcePublication> SourceHook<S, P> {
    pub(super) fn new(parts: SourceHookParts<S, P>) -> Self {
        let leases = Vec::with_capacity(parts.units.len());
        Self {
            publication: parts.publication,
            units: parts.units,
            durability: parts.durability,
            indexes: parts.indexes,
            derived: parts.derived,
            finalizer: parts.finalizer,
            leases,
            notes: PublishNotes::new(),
            draws: parts.draws,
            ran: false,
        }
    }

    /// Restore the source and finalizer after a definitely absent batch.
    pub(super) fn abort(&mut self, error: LiteError) -> LiteError {
        let error = self.publication.take().abort(error);
        match self.finalizer.take() {
            Some(finalizer) => finalizer.abort(error),
            None => error,
        }
    }
}

#[cfg(feature = "sql")]
impl<S: StorageEngine, P: PreparedSourcePublication> PublishHook for SourceHook<S, P> {
    fn after_durable(&mut self, commit: CommitId) {
        if let Some(publication) = &mut self.publication {
            publication.apply(commit);
        }
        for unit in &mut self.units {
            unit.apply(commit);
        }
        if let Some((durability, _)) = &mut self.durability {
            durability.apply(commit);
        }
        for derived in &mut self.derived {
            derived.apply(commit);
        }
        if let Some(finalizer) = &mut self.finalizer {
            finalizer.apply(commit);
        }
    }

    fn at_publish(&mut self, commit: CommitId) {
        if let Some(publication) = self.publication.take() {
            self.notes.extend(publication.expose(commit));
        }
        for unit in self.units.drain(..) {
            let (lease, notes) = unit.expose(commit);
            self.leases.push(lease);
            self.notes.extend(notes);
        }
        if let Some((durability, index_flush)) = self.durability.take() {
            self.notes.extend(durability.expose(commit));
            self.indexes.mark_flushed(index_flush);
        }
        for derived in self.derived.drain(..) {
            self.notes.extend(derived.expose(commit));
        }
        if let Some(finalizer) = self.finalizer.take() {
            self.notes.extend(finalizer.expose(commit));
        }
        self.draws.snapshots().bump_source_seq();
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }

    fn draws(&self) -> Option<&OrdinalDraws> {
        Some(&self.draws)
    }
}

/// Runs one finalizer at the publication point of an empty commit.
struct FinalizerHook {
    finalizer: Option<Box<dyn SourceCommitFinalizer>>,
    notes: PublishNotes,
    draws: Arc<OrdinalDraws>,
    ran: bool,
}

impl PublishHook for FinalizerHook {
    fn after_durable(&mut self, commit: CommitId) {
        if let Some(finalizer) = &mut self.finalizer {
            finalizer.apply(commit);
        }
    }

    fn at_publish(&mut self, commit: CommitId) {
        if let Some(finalizer) = self.finalizer.take() {
            self.notes.extend(finalizer.expose(commit));
        }
        self.draws.snapshots().bump_source_seq();
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }

    fn draws(&self) -> Option<&OrdinalDraws> {
        Some(&self.draws)
    }
}

/// Expose `finalizer` at an empty storage commit, under the reader gate.
///
/// A write that stores nothing still changes what readers see when its
/// finalizer does, such as a CSR refresh from the live rows. The empty
/// commit gives that change its own commit, so no capture pairs it with an
/// earlier commit. `draws` publish with that commit. The deferred notes run
/// after the commit. A refused commit aborts `finalizer`.
pub(crate) async fn expose_at_empty_commit<S: StorageEngine>(
    storage: &S,
    finalizer: Box<dyn SourceCommitFinalizer>,
    draws: Arc<OrdinalDraws>,
) -> Result<(), LiteError> {
    let mut hook = FinalizerHook {
        finalizer: Some(finalizer),
        notes: PublishNotes::new(),
        draws,
        ran: false,
    };
    let outcome = storage.batch_write_published(&[], &mut hook).await;
    let FinalizerHook {
        finalizer, notes, ..
    } = hook;
    notes.handle();
    match (outcome, finalizer) {
        (Ok(_), _) => Ok(()),
        (Err(error), Some(finalizer)) => Err(finalizer.abort(error)),
        (Err(error), None) => Err(error),
    }
}
