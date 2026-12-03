// SPDX-License-Identifier: Apache-2.0

//! Text index reindex for document changes that came from Origin, a peer, or
//! the replay at open. Local writes publish their text through the prepared
//! document commit. The work is done by `engine::fts::maintain`.

use crate::engine::fts::maintain;
use crate::engine::fts::maintain::FtsOutbound;
use crate::engine::fts::manager::TextStamp;
use crate::error::LiteError;
use crate::nodedb::core::types::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Bring the text entries of `doc_ids` in line with their current CRDT
    /// state at `stamp`, without staging anything for Origin. Used for
    /// changes that came from Origin or a peer, and for the replay at open.
    pub(crate) fn reindex_documents_local<'a>(
        &self,
        collection: &str,
        doc_ids: impl IntoIterator<Item = &'a str>,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if self
            .fts_state
            .manager
            .lock_or_recover()
            .is_suspended(collection)
        {
            return Ok(());
        }
        if let Err(error) = maintain::reindex_crdt_documents(
            &self.fts_state,
            &self.crdt,
            None::<&FtsOutbound<S>>,
            collection,
            doc_ids,
            stamp,
        ) {
            match error {
                LiteError::Backpressure { detail } => {
                    tracing::warn!(
                        collection = %collection,
                        error = %detail,
                        "local FTS reindex exceeded FTS memory budget; suspending collection"
                    );
                    self.fts_state
                        .manager
                        .lock_or_recover()
                        .suspend_collection(collection, detail)?;
                    self.fts_state.distrust_checkpoint();
                }
                other => return Err(other),
            }
        }
        Ok(())
    }
}
