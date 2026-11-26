// SPDX-License-Identifier: Apache-2.0
//! What one document purge removed.

use crate::storage::engine::CompactionOutcome;

/// What [`NodeDbLite::document_purge`](crate::NodeDbLite::document_purge) removed.
///
/// An absent document with no stored trace reports nothing removed: every
/// count is zero and every flag is `false`. `compaction` still reports the
/// compaction the purge ran.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PurgeOutcome {
    /// The current document, or the current strict row, existed.
    pub document: bool,
    /// Stored bitemporal history versions removed.
    pub history_versions: u64,
    /// Secondary-index entries removed.
    pub index_entries: u64,
    /// Vector indexes that held a vector of the document.
    pub vector_indexes: u64,
    /// Sparse-vector indexes that held the document.
    pub sparse_indexes: u64,
    /// R-tree entries of the document, live and ended, removed.
    pub spatial_entries: u64,
    /// A full-text index held text of the document.
    pub text: bool,
    /// Materialized-view rows of a strict row, current and past, erased.
    pub view_rows: u64,
    /// Outbound queue entries dropped before they left the device.
    pub outbound_entries: u64,
    /// The vector and storage compaction that ran after the purge commit.
    ///
    /// Its counts cover every collection, not only the purged document.
    pub compaction: CompactionOutcome,
}

impl PurgeOutcome {
    /// Whether the purge removed anything of the document.
    pub fn removed_anything(&self) -> bool {
        self.document
            || self.history_versions > 0
            || self.index_entries > 0
            || self.vector_indexes > 0
            || self.sparse_indexes > 0
            || self.spatial_entries > 0
            || self.text
            || self.view_rows > 0
            || self.outbound_entries > 0
    }
}
