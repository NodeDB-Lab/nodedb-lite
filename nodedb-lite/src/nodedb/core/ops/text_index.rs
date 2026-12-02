// SPDX-License-Identifier: Apache-2.0

//! Text index reindex for document changes that came from Origin, a peer, or
//! the replay at open. Local writes publish their text through the prepared
//! document commit. The work is done by `engine::fts::maintain`.

use crate::engine::fts::maintain;
use crate::engine::fts::maintain::FtsOutbound;
use crate::engine::fts::manager::TextStamp;
use crate::error::LiteError;
use crate::nodedb::core::types::NodeDbLite;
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
        maintain::reindex_crdt_documents(
            &self.fts_state,
            &self.crdt,
            None::<&FtsOutbound<S>>,
            collection,
            doc_ids,
            stamp,
        )
    }
}
