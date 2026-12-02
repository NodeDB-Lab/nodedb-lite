// SPDX-License-Identifier: BUSL-1.1

//! Bind native publication to its checked owner before durable storage.

use std::sync::{Arc, Mutex};

use super::checkpoint::CrdtWrite;
use super::prepared_persist::PreparedCrdtCommit;
use super::types::CrdtEngine;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;

/// The checked engine and candidate move together through durable storage.
#[must_use]
pub(crate) struct BoundPreparedCrdtCommit {
    owner: Arc<Mutex<CrdtEngine>>,
    commit: PreparedCrdtCommit,
}

/// Keep source content excluded until derived publication and finalizers finish.
#[must_use = "retain this guard until derived publication and finalizers finish"]
pub(crate) struct PublishedCrdtLease {
    _lease: Arc<()>,
}

impl PublishedCrdtLease {
    pub(super) fn new(lease: Arc<()>) -> Self {
        Self { _lease: lease }
    }
}

impl PreparedCrdtCommit {
    /// Check ownership before storage. An error retains the candidate for its original engine.
    pub(crate) fn bind(
        self,
        owner: Arc<Mutex<CrdtEngine>>,
    ) -> Result<BoundPreparedCrdtCommit, Box<(LiteError, Self)>> {
        let checked = owner.lock_or_recover().check_unit_owner(self.unit());
        if let Err(error) = checked {
            return Err(Box::new((error, self)));
        }
        Ok(BoundPreparedCrdtCommit {
            owner,
            commit: self,
        })
    }
}

impl BoundPreparedCrdtCommit {
    pub(super) fn prepared(&self) -> &PreparedCrdtCommit {
        &self.commit
    }

    pub(super) fn owner(&self) -> Arc<Mutex<CrdtEngine>> {
        Arc::clone(&self.owner)
    }

    /// Read the frozen native persistence payload.
    pub(crate) fn state_write(&self) -> Option<&CrdtWrite> {
        self.commit.state_write()
    }

    /// Stage work that stays invisible until [`Self::expose`]. The reader gate is free.
    pub(crate) fn apply(&mut self, _commit: CommitId) {}

    /// Publish through the original checked owner after atomic storage commits.
    ///
    /// The storage reader gate is held for write. The replaced state drops with the notes.
    pub(crate) fn expose(self, _commit: CommitId) -> (PublishedCrdtLease, PublishNotes) {
        let mut notes = PublishNotes::new();
        let lease = self
            .owner
            .lock_or_recover()
            .publish_unit_into(self.commit, &mut notes);
        (lease, notes)
    }
}

#[cfg(test)]
#[path = "bound_tests.rs"]
mod tests;
