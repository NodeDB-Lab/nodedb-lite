// SPDX-License-Identifier: Apache-2.0

//! What one storage compaction reclaimed.

/// Summary of what a [`StorageEngine::compact`] call reclaimed.
///
/// Lite-owned (not a pagedb type) so the trait doesn't force pagedb types on
/// non-pagedb impls. The pagedb-backed engine maps `pagedb::CompactStats` into
/// this; other engines return the `Default` (all-zero) value from the trait's
/// default no-op `compact`.
///
/// [`StorageEngine::compact`]: crate::storage::engine::StorageEngine::compact
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompactionOutcome {
    /// Number of underlying pages reclaimed (moved to free-list or freed by
    /// repacking). Zero for engines with nothing to compact.
    pub reclaimed_pages: u64,
    /// Number of segment files repacked.
    pub segments_repacked: u32,
    /// Bytes truncated from the backing file by lowering the high-water mark.
    pub file_bytes_freed: u64,
    /// Retired segment files reclaimed.
    ///
    /// A segment replacement normally reclaims its predecessor as part of the
    /// commit, so this counts the remainder: segments whose retirement was
    /// deferred because a reader still pinned them, and files left behind by a
    /// process that died mid-retirement.
    pub reclaimed_segments: u64,
    /// Bytes freed by deleting tombstoned segment files.
    pub segment_bytes_freed: u64,
    /// Soft-deleted HNSW nodes removed before the storage compaction.
    ///
    /// A node a retained system-time cut still reads stays. Storage engines
    /// report zero: [`NodeDbLite::compact`](crate::NodeDbLite::compact) fills it.
    #[serde(default)]
    pub vector_nodes_removed: u64,
    /// True when storage compaction skipped because an open reader pinned the page range.
    #[serde(default)]
    pub declined_readers_pinned: bool,
}
