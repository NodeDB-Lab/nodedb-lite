//! `StorageEngine` trait: the async key-value blob interface.
//!
//! All persistent storage on the edge goes through this trait. pagedb is the
//! backend on every target — native via platform async I/O and WASM via the
//! OPFS worker. The engines above (HNSW, CSR, Loro) serialize their data to
//! opaque blobs and store them here. The storage layer never interprets the
//! data.

use std::sync::Arc;

use async_trait::async_trait;

use crate::error::LiteError;
use crate::storage::pinned_read::PinnedRead;
use crate::storage::publish_hook::{CommitId, PublishHook, UNNUMBERED_COMMIT, publish_unnumbered};
use crate::storage::snapshot::SnapshotCore;
use nodedb_types::Namespace;

pub use crate::storage::compaction_outcome::CompactionOutcome;
pub use crate::storage::garbage::StorageGarbage;
pub use crate::storage::scan_budget::{KvPair, PrefixScan, PrefixScanLimit};
pub(crate) use crate::storage::scan_budget::{check_prefix_cursor, prefix_scan_budget_error};

/// A write operation for batch writes.
#[derive(Debug, Clone)]
pub enum WriteOp {
    /// Insert or update a key-value pair.
    Put {
        ns: Namespace,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    /// Delete a key.
    Delete { ns: Namespace, key: Vec<u8> },
}

/// Async key-value blob storage backend.
///
/// Implementations must be `Send + Sync + 'static` to be shareable across
/// async tasks and engine threads.
///
/// All operations are keyed by `(Namespace, key)`. Values are opaque byte
/// slices — the storage layer never interprets them.
#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
pub trait StorageEngine: Send + Sync + 'static {
    /// Get a value by namespace and key.
    ///
    /// Returns `None` if the key does not exist.
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError>;

    /// Put (insert or overwrite) a value.
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError>;

    /// Delete a key. No-op if the key does not exist.
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError>;

    /// Scan all keys with a given prefix in a namespace.
    ///
    /// Returns `(key, value)` pairs ordered by key. The prefix match is
    /// bytewise: `key.starts_with(prefix)`.
    ///
    /// If `prefix` is empty, returns all entries in the namespace.
    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError>;

    /// Read at most `limit` keys where `start <= key < end`, without reading values.
    ///
    /// Open bounds span the namespace. Results use ascending byte order and omit the namespace prefix.
    /// Zero returns no keys while preserving storage availability checks.
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError>;

    /// Read at most `limit` prefix records, ordered by key.
    ///
    /// Implementations stop inside storage before materializing additional records.
    /// Zero returns no records. Positive limits require backend support.
    async fn scan_prefix_bounded(
        &self,
        _ns: Namespace,
        _prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        Err(LiteError::Unsupported {
            detail: "bounded prefix scans require backend support".into(),
        })
    }

    /// Read prefix records within count and serialized key-plus-value budgets.
    ///
    /// Limits report remaining records without returning oversized values.
    /// Budgets exclude allocation overhead and cached pages.
    async fn scan_prefix_budgeted(
        &self,
        _ns: Namespace,
        _prefix: &[u8],
        max_records: usize,
        _max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        if max_records == 0 {
            return Ok(PrefixScan::default());
        }
        Err(LiteError::Unsupported {
            detail: "budgeted prefix scans require backend support".into(),
        })
    }

    /// Read prefix rows after an exclusive, namespace-free cursor within both budgets.
    ///
    /// The cursor must match `prefix`. Rows remain strictly increasing and prefix-confined.
    /// Resume from the last retained key. Continuation never advances past an excluded row.
    /// Empty byte-limited batches return an error when `max_records` is positive.
    /// Zero records returns an empty batch and ignores the cursor.
    /// Budgets count serialized keys plus values.
    /// Every backend must stop within storage before materializing records beyond these budgets.
    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError>;

    /// Atomically apply a batch of writes.
    ///
    /// All operations commit together or remain absent. An error does not prove absence.
    /// After this call completes, a subsequent successful read observes its final outcome.
    /// No part of this batch can commit later, after that read completes.
    /// An uncertain backend must return read errors until recovery, never a stale successful read.
    /// Callers resolve ambiguous errors with an exact receipt included in this atomic batch.
    /// Dropping this future provides no outcome guarantee. Durable callers retain owned work through completion.
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError>;

    /// Atomically apply a batch of writes and run `hook` at its publication point.
    ///
    /// Outcome rules match [`Self::batch_write`].
    /// The pagedb engine runs `hook` inside the commit, as [`PublishHook`] describes.
    /// It returns the commit id. An empty batch still commits, so the hook runs under the gate.
    ///
    /// This default serves engines without a publication point, such as test doubles.
    /// It runs [`Self::batch_write`], then both hooks with [`UNNUMBERED_COMMIT`], then returns `None`.
    /// A failed batch write runs no hook.
    ///
    /// [`PublishHook`]: crate::storage::publish_hook::PublishHook
    /// [`UNNUMBERED_COMMIT`]: crate::storage::publish_hook::UNNUMBERED_COMMIT
    async fn batch_write_published(
        &self,
        ops: &[WriteOp],
        hook: &mut dyn PublishHook,
    ) -> Result<Option<CommitId>, LiteError> {
        self.batch_write(ops).await?;
        publish_unnumbered(hook);
        Ok(None)
    }

    /// Count the number of entries in a namespace.
    ///
    /// Useful for cold-start progress reporting and memory governor decisions.
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError>;

    /// Compact the backing store, reclaiming dead pages and (when possible)
    /// truncating the file to bound on-disk growth.
    ///
    /// The default implementation is a no-op returning a zero
    /// [`CompactionOutcome`], so engines with nothing to compact (in-memory
    /// stores, test doubles) need not override it. The pagedb-backed engine
    /// overrides this to drain the deferred-free list, truncate `main.db`, AND
    /// delete tombstoned segment files.
    ///
    /// Reclaiming tombstones belongs here because compaction is the only
    /// "reclaim disk" operation callers know to run, and tombstones are by far
    /// the largest reclaimable thing: a segment replacement retires its
    /// predecessor and nothing else ever deletes it.
    async fn compact(&self) -> Result<CompactionOutcome, LiteError> {
        Ok(CompactionOutcome::default())
    }

    /// Count the free and allocated pages of the backing store.
    ///
    /// The automatic compaction task reads it and skips a pass whose free
    /// pages fall below the ratio in [`StorageGarbage`]. The default reports
    /// no free page, so an engine with nothing to compact is never compacted
    /// automatically. The pagedb-backed engine reads its free list and its
    /// allocation high-water mark.
    async fn garbage_estimate(&self) -> Result<StorageGarbage, LiteError> {
        Ok(StorageGarbage::default())
    }

    /// Whether this store accepts writes.
    ///
    /// A database opened over a [`StoreAccess::ReadOnly`] store writes
    /// nothing at open and refuses every write after it. An engine that
    /// reports `ReadOnly` must itself refuse every write with
    /// [`LiteError::ReadOnly`]: it is the last barrier for a write path
    /// outside the database's admission. The default is
    /// [`StoreAccess::ReadWrite`].
    ///
    /// [`StoreAccess::ReadOnly`]: crate::storage::access::StoreAccess::ReadOnly
    /// [`StoreAccess::ReadWrite`]: crate::storage::access::StoreAccess::ReadWrite
    fn access(&self) -> crate::storage::access::StoreAccess {
        crate::storage::access::StoreAccess::ReadWrite
    }

    /// Range scan: return up to `limit` entries where key >= `start`.
    ///
    /// Results are ordered by key (lexicographic byte order).
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError>;

    /// Bounded range scan: return entries where `start <= key < end`.
    ///
    /// - `start = None` means the beginning of the namespace.
    /// - `end = None` means the end of the namespace.
    /// - `limit = None` means no cap.
    ///
    /// Results are ordered by key (lexicographic byte order).
    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError>;

    /// Pin a reader at the latest published commit and capture its cut from `snapshots`.
    ///
    /// The capture runs inside reader admission and receives the pinned commit.
    /// No commit publishes while it runs.
    /// State a [`PublishHook::at_publish`] writes is therefore at that commit.
    /// The capture registers the pin, so the purge horizon stays at or below its ordinal until the pin drops.
    /// The pagedb engine pins a non-abortable reader. A writer never waits on it.
    ///
    /// A poisoned pagedb `Db` refuses new `begin_snapshot_read` calls (`ensure_usable()`
    /// inside `pagedb::Db::admit_current`), while open `PinnedRead` handles continue
    /// reading their pinned commit (`ReadTxn` skips `ensure_usable`).
    ///
    /// This default serves engines without a pinned reader, such as test doubles.
    /// It captures at [`UNNUMBERED_COMMIT`]. Its `*_in` reads see the latest state.
    async fn begin_snapshot_read(
        &self,
        snapshots: &Arc<SnapshotCore>,
    ) -> Result<PinnedRead, LiteError> {
        Ok(PinnedRead::unpinned(snapshots.capture(UNNUMBERED_COMMIT)))
    }

    /// [`Self::get`] at the commit `pin` holds.
    async fn get_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, LiteError> {
        pin.require_unpinned()?;
        self.get(ns, key).await
    }

    /// [`Self::scan_prefix`] at the commit `pin` holds.
    async fn scan_prefix_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
    ) -> Result<Vec<KvPair>, LiteError> {
        pin.require_unpinned()?;
        self.scan_prefix(ns, prefix).await
    }

    /// [`Self::scan_keys_range`] at the commit `pin` holds.
    async fn scan_keys_range_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        pin.require_unpinned()?;
        self.scan_keys_range(ns, start, end, limit).await
    }

    /// [`Self::scan_prefix_bounded`] at the commit `pin` holds.
    async fn scan_prefix_bounded_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        pin.require_unpinned()?;
        self.scan_prefix_bounded(ns, prefix, limit).await
    }

    /// [`Self::scan_prefix_budgeted`] at the commit `pin` holds.
    async fn scan_prefix_budgeted_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        pin.require_unpinned()?;
        self.scan_prefix_budgeted(ns, prefix, max_records, max_bytes)
            .await
    }

    /// [`Self::scan_prefix_from_budgeted`] at the commit `pin` holds.
    async fn scan_prefix_from_budgeted_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        pin.require_unpinned()?;
        self.scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await
    }

    /// [`Self::count`] at the commit `pin` holds.
    async fn count_in(&self, pin: &PinnedRead, ns: Namespace) -> Result<u64, LiteError> {
        pin.require_unpinned()?;
        self.count(ns).await
    }

    /// [`Self::scan_range`] at the commit `pin` holds.
    async fn scan_range_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        pin.require_unpinned()?;
        self.scan_range(ns, start, limit).await
    }

    /// [`Self::scan_range_bounded`] at the commit `pin` holds.
    async fn scan_range_bounded_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        pin.require_unpinned()?;
        self.scan_range_bounded(ns, start, end, limit).await
    }

    /// Return this engine's vector segment operations interface if supported.
    ///
    /// `PagedbStorage` returns `Some(self)`. Test doubles return `None`,
    /// falling back to the legacy blob checkpoint path.
    ///
    /// Only available on non-WASM targets (mmap is required).
    #[cfg(all(not(target_arch = "wasm32"), feature = "vector"))]
    fn as_vector_segment_ext(
        &self,
    ) -> Option<&dyn crate::storage::vector_segment_ext::VectorSegmentExt> {
        None
    }

    /// Return this engine's array segment operations interface if supported.
    ///
    /// `PagedbStorage` returns `Some(self)`. Test doubles return `None`,
    /// falling back to the KV blob path.
    ///
    /// Only available on non-WASM targets.
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    fn as_array_segment_ext(
        &self,
    ) -> Option<&dyn crate::storage::array_segment_ext::ArraySegmentExt> {
        None
    }

    /// Return this engine's FTS segment operations interface if supported.
    ///
    /// `PagedbStorage` returns `Some(self)`. Test doubles return `None`,
    /// falling back to the KV blob path where each term's postings are stored
    /// as a separate B+ tree entry.
    ///
    /// Only available on non-WASM targets.
    #[cfg(not(target_arch = "wasm32"))]
    fn as_fts_segment_ext(&self) -> Option<&dyn crate::storage::fts_segment_ext::FtsSegmentExt> {
        None
    }

    /// Return this engine's columnar segment operations interface if supported.
    ///
    /// `PagedbStorage` returns `Some(self)`. Test doubles return `None`,
    /// falling back to the KV blob path for large segment bytes.
    ///
    /// Only available on non-WASM targets.
    #[cfg(not(target_arch = "wasm32"))]
    fn as_columnar_segment_ext(
        &self,
    ) -> Option<&dyn crate::storage::columnar_segment_ext::ColumnarSegmentExt> {
        None
    }

    /// Return this engine's graph segment operations interface if supported.
    ///
    /// `PagedbStorage` returns `Some(self)`. Test doubles return `None`,
    /// falling back to the legacy `Namespace::Graph` KV blob path for CSR
    /// adjacency checkpoints.
    ///
    /// Only available on non-WASM targets.
    #[cfg(not(target_arch = "wasm32"))]
    fn as_graph_segment_ext(
        &self,
    ) -> Option<&dyn crate::storage::graph_segment_ext::GraphSegmentExt> {
        None
    }

    /// Return this engine's spatial segment operations interface if supported.
    ///
    /// `PagedbStorage` returns `Some(self)`. Test doubles return `None`,
    /// falling back to the legacy `Namespace::Spatial` KV blob path for R-tree
    /// checkpoint blobs.
    ///
    /// Only available on non-WASM targets.
    #[cfg(all(not(target_arch = "wasm32"), feature = "spatial"))]
    fn as_spatial_segment_ext(
        &self,
    ) -> Option<&dyn crate::storage::spatial_segment_ext::SpatialSegmentExt> {
        None
    }

    /// Return the last active storage write error, if the most recent write failed.
    ///
    /// Cleared on the next successful write. Cheap and non-blocking for `health()`.
    fn last_write_error(&self) -> Option<String> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn write_op_debug() {
        let op = WriteOp::Put {
            ns: Namespace::Vector,
            key: vec![1, 2],
            value: vec![3, 4],
        };
        let dbg = format!("{op:?}");
        assert!(dbg.contains("Put"));
        assert!(dbg.contains("Vector"));
    }
}
