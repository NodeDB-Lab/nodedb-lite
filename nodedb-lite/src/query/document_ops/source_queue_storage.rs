// SPDX-License-Identifier: Apache-2.0

//! Count source-commit outbox I/O without changing backend behavior.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use nodedb_types::Namespace;

use crate::PagedbStorageDefault;
use crate::error::LiteError;
use crate::storage::engine::{KvPair, PrefixScan, StorageEngine, WriteOp};
use crate::storage::pinned_read::PinnedRead;
use crate::storage::publish_hook::{CommitId, PublishHook};
use crate::storage::snapshot::SnapshotCore;

#[derive(Default)]
pub(super) struct QueueIo {
    pub(super) scans: AtomicUsize,
    pub(super) gets: AtomicUsize,
    pub(super) puts: AtomicUsize,
    pub(super) put_bytes: AtomicUsize,
    pub(super) bulk_puts: AtomicUsize,
    pub(super) fail_batch: AtomicBool,
}

impl QueueIo {
    pub(super) fn reset(&self) {
        for value in [
            &self.scans,
            &self.gets,
            &self.puts,
            &self.put_bytes,
            &self.bulk_puts,
        ] {
            value.store(0, Ordering::SeqCst);
        }
    }
}

pub(super) struct QueueStorage {
    pub(super) inner: PagedbStorageDefault,
    pub(super) io: Arc<QueueIo>,
}

impl QueueStorage {
    fn record_get(&self, ns: Namespace, key: &[u8]) {
        if ns == Namespace::Crdt && key.starts_with(b"delta:") {
            self.io.gets.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn record_scan(&self, ns: Namespace) {
        if ns == Namespace::Crdt {
            self.io.scans.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn prepare_batch(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        if self.io.fail_batch.swap(false, Ordering::SeqCst) {
            return Err(LiteError::Storage {
                detail: "injected source batch error".into(),
            });
        }
        for op in ops {
            if let WriteOp::Put {
                ns: Namespace::Crdt,
                key,
                value,
            } = op
            {
                if key.starts_with(b"delta:") {
                    self.io.puts.fetch_add(1, Ordering::SeqCst);
                    self.io.put_bytes.fetch_add(value.len(), Ordering::SeqCst);
                } else if key == b"crdt:pending_deltas" {
                    self.io.bulk_puts.fetch_add(1, Ordering::SeqCst);
                }
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl StorageEngine for QueueStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        self.record_get(ns, key);
        self.inner.get(ns, key).await
    }

    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }

    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }

    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_prefix(ns, prefix).await
    }

    async fn scan_prefix_bounded(
        &self,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_prefix_bounded(ns, prefix, limit).await
    }

    async fn scan_prefix_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        records: usize,
        bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_prefix_budgeted(ns, prefix, records, bytes)
            .await
    }

    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after: Option<&[u8]>,
        records: usize,
        bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after, records, bytes)
            .await
    }

    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        self.prepare_batch(ops)?;
        self.inner.batch_write(ops).await
    }

    async fn batch_write_published(
        &self,
        ops: &[WriteOp],
        hook: &mut dyn PublishHook,
    ) -> Result<Option<CommitId>, LiteError> {
        self.prepare_batch(ops)?;
        self.inner.batch_write_published(ops, hook).await
    }

    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }

    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_range(ns, start, limit).await
    }

    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_keys_range(ns, start, end, limit).await
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }

    async fn begin_snapshot_read(
        &self,
        snapshots: &Arc<SnapshotCore>,
    ) -> Result<PinnedRead, LiteError> {
        self.inner.begin_snapshot_read(snapshots).await
    }

    async fn get_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, LiteError> {
        self.record_get(ns, key);
        self.inner.get_in(pin, ns, key).await
    }

    async fn scan_prefix_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_prefix_in(pin, ns, prefix).await
    }

    async fn scan_keys_range_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_keys_range_in(pin, ns, start, end, limit)
            .await
    }

    async fn scan_prefix_bounded_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_prefix_bounded_in(pin, ns, prefix, limit)
            .await
    }

    async fn scan_prefix_budgeted_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_prefix_budgeted_in(pin, ns, prefix, max_records, max_bytes)
            .await
    }

    async fn scan_prefix_from_budgeted_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_prefix_from_budgeted_in(pin, ns, prefix, after_key, max_records, max_bytes)
            .await
    }

    async fn count_in(&self, pin: &PinnedRead, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count_in(pin, ns).await
    }

    async fn scan_range_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner.scan_range_in(pin, ns, start, limit).await
    }

    async fn scan_range_bounded_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_scan(ns);
        self.inner
            .scan_range_bounded_in(pin, ns, start, end, limit)
            .await
    }
}
