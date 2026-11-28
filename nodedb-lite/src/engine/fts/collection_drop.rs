// SPDX-License-Identifier: Apache-2.0

//! The drop of a collection's text, staged for a batch another source
//! commits.
//!
//! The batch marks the text checkpoint incomplete and writes the
//! collection's declaration tombstone. Once it commits, the live manager
//! drops the collection's declaration and every posting. A sync purge drops
//! a collection this way, and wasm32 builds have no sync client.

use std::sync::Arc;

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::WriteOp;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::FtsState;
use super::manager::CollectionReplacement;

/// The live side of a collection's text drop, exposed once its batch commits.
pub(crate) struct PreparedTextDrop {
    fts: Arc<FtsState>,
    collection: String,
    /// The empty replacement that installs the declaration tombstone.
    replacement: CollectionReplacement,
}

impl FtsState {
    /// Stage the drop of `collection`'s text: the batch writes and the live
    /// change the batch exposes. Changes nothing.
    ///
    /// Fails with `Backpressure` when the collection's declaration revisions
    /// are exhausted.
    pub(crate) fn prepare_collection_drop(
        self: &Arc<Self>,
        collection: &str,
    ) -> Result<(Vec<WriteOp>, PreparedTextDrop), LiteError> {
        let (revision, replacement) = {
            let manager = self.manager.lock().map_err(|_| LiteError::LockPoisoned)?;
            let record = manager.next_declaration_record(collection, &None)?;
            let revision = record.revision;
            (revision, manager.begin_replacement(collection, record)?)
        };
        let writes = vec![
            super::checkpoint::checkpoint_incomplete_op()?,
            super::catalog::declaration_tombstone_op(collection, revision)?,
        ];
        Ok((
            writes,
            PreparedTextDrop {
                fts: Arc::clone(self),
                collection: collection.to_owned(),
                replacement,
            },
        ))
    }
}

impl PreparedSourcePublication for PreparedTextDrop {
    /// Install the tombstone, then drop every posting of the collection.
    ///
    /// The batch is durable and marks the text checkpoint incomplete, so a
    /// refusal leaves the live index behind it. The refusal fences source
    /// commits after the gate. The reopen rebuilds the text from the rows.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            fts,
            collection,
            replacement,
        } = self;
        let applied = {
            let mut manager = fts.manager.lock_or_recover();
            manager
                .publish_replacement(replacement)
                .and_then(|()| manager.drop_collection(&collection))
        };
        let mut notes = PublishNotes::new();
        if let Err(error) = applied {
            let commits = Arc::clone(&fts.commits);
            notes.after_gate(move || {
                let detail = format!(
                    "the text index refused the committed drop of '{collection}': {error}. Reopen the database before writing"
                );
                tracing::error!(%detail, "fenced source commits after a text index refusal");
                commits.fence(detail);
            });
        }
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
