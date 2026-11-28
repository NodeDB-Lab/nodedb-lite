// SPDX-License-Identifier: Apache-2.0

//! The removal of a dropped strict collection from memory, published with
//! the batch that drops its rows.

use std::sync::Arc;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::engine::StrictEngine;

/// Removes strict collection `name` from memory once its drop commits.
pub(crate) struct ForgetStrictCollection<S: StorageEngine> {
    strict: Arc<StrictEngine<S>>,
    name: String,
}

impl<S: StorageEngine> ForgetStrictCollection<S> {
    pub(crate) fn new(strict: &Arc<StrictEngine<S>>, name: &str) -> Self {
        Self {
            strict: Arc::clone(strict),
            name: name.to_owned(),
        }
    }
}

impl<S: StorageEngine> PreparedSourcePublication for ForgetStrictCollection<S> {
    /// The removed collection state drops after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let removed = match self.strict.collections.write() {
            Ok(mut collections) => collections.remove(&self.name),
            Err(poisoned) => poisoned.into_inner().remove(&self.name),
        };
        let mut notes = PublishNotes::new();
        notes.defer_drop(removed);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
