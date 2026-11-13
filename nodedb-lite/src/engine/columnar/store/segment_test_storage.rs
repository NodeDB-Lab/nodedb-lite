// SPDX-License-Identifier: Apache-2.0
//! Segment test storage with write errors and a one-shot read pause.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};

use async_trait::async_trait;
use nodedb_types::Namespace;

use crate::PagedbStorageMem;
use crate::error::LiteError;
use crate::storage::engine::{KvPair, StorageEngine, WriteOp};

/// In-memory storage that refuses segment byte writes while
/// `fail_segments` is set.
pub(super) struct SegmentFaultStorage {
    inner: PagedbStorageMem,
    pub(super) source_error: AtomicU8,
    pub(super) pause_source: AtomicBool,
    pub(super) source_entered: tokio::sync::Notify,
    pub(super) resume_source: tokio::sync::Notify,
    pub(super) fail_segments: AtomicBool,
    pub(super) pause_segment_read: AtomicBool,
    pub(super) segment_reads: AtomicUsize,
    pub(super) read_entered: tokio::sync::Notify,
    pub(super) resume_read: tokio::sync::Notify,
}

impl SegmentFaultStorage {
    pub(super) async fn open() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
            source_error: AtomicU8::new(0),
            pause_source: AtomicBool::new(false),
            source_entered: tokio::sync::Notify::new(),
            resume_source: tokio::sync::Notify::new(),
            fail_segments: AtomicBool::new(false),
            pause_segment_read: AtomicBool::new(false),
            segment_reads: AtomicUsize::new(0),
            read_entered: tokio::sync::Notify::new(),
            resume_read: tokio::sync::Notify::new(),
        }
    }
}

#[async_trait]
impl StorageEngine for SegmentFaultStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        if ns == Namespace::Meta
            && key == b"source_commit_receipt"
            && self.source_error.load(Ordering::SeqCst) == 4
        {
            return Err(LiteError::Storage {
                detail: "injected unreadable source receipt".into(),
            });
        }
        let bytes = self.inner.get(ns, key).await?;
        let segment = ns == Namespace::Columnar && key.windows(5).any(|window| window == b":seg:");
        if segment {
            self.segment_reads.fetch_add(1, Ordering::SeqCst);
        }
        if segment && self.pause_segment_read.swap(false, Ordering::SeqCst) {
            self.read_entered.notify_one();
            self.resume_read.notified().await;
        }
        Ok(bytes)
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        let segment = ns == Namespace::Columnar && key.windows(5).any(|w| w == b":seg:");
        if segment && self.fail_segments.load(Ordering::SeqCst) {
            return Err(LiteError::Storage {
                detail: "injected segment write error".into(),
            });
        }
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await
    }

    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_range(ns, start, limit).await
    }
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.inner.scan_keys_range(ns, start, end, limit).await
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let source = ops.iter().any(|op| matches!(op, WriteOp::Put { ns: Namespace::Meta, key, .. } if key == b"source_commit_receipt"));
        if source && self.pause_source.swap(false, Ordering::SeqCst) {
            self.source_entered.notify_one();
            self.resume_source.notified().await;
        }
        let mode = self.source_error.load(Ordering::SeqCst);
        if source && mode == 1 {
            return Err(LiteError::Storage {
                detail: "injected source precommit error".into(),
            });
        }
        self.inner.batch_write(ops).await?;
        if source && (mode == 2 || mode == 3) {
            if mode == 3 {
                self.source_error.store(4, Ordering::SeqCst);
            }
            return Err(LiteError::Storage {
                detail: "injected source postcommit error".into(),
            });
        }
        Ok(())
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}
