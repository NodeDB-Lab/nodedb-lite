// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, AtomicUsize, Ordering};

use async_trait::async_trait;
use nodedb_types::Namespace;
use tokio::sync::Notify;

use crate::{
    error::LiteError,
    storage::{
        engine::{KvPair, StorageEngine, WriteOp},
        pagedb_storage::PagedbStorageMem,
    },
};

pub(crate) struct InterruptedStorage {
    pub inner: PagedbStorageMem,
    pub mode: AtomicU8,
    pub unreadable: AtomicBool,
    pub pause_pending_get: AtomicBool,
    pub delete_after_pending_get: AtomicBool,
    pub panic_pending_get: AtomicBool,
    pub count_calls: AtomicU64,
    pub payload_scans: AtomicU64,
    pub key_scans: AtomicU64,
    pub key_scan_limit: AtomicUsize,
    pub entered: Notify,
    pub release: Notify,
}

impl InterruptedStorage {
    pub async fn new() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            mode: AtomicU8::new(0),
            unreadable: AtomicBool::new(false),
            pause_pending_get: AtomicBool::new(false),
            delete_after_pending_get: AtomicBool::new(false),
            panic_pending_get: AtomicBool::new(false),
            count_calls: AtomicU64::new(0),
            payload_scans: AtomicU64::new(0),
            key_scans: AtomicU64::new(0),
            key_scan_limit: AtomicUsize::new(0),
            entered: Notify::new(),
            release: Notify::new(),
        }
    }
}

impl InterruptedStorage {
    pub fn reset_reads(&self) {
        self.count_calls.store(0, Ordering::SeqCst);
        self.payload_scans.store(0, Ordering::SeqCst);
        self.key_scans.store(0, Ordering::SeqCst);
        self.key_scan_limit.store(0, Ordering::SeqCst);
    }

    fn record_payload_scan(&self, namespace: Namespace) {
        if is_pending(namespace) {
            self.payload_scans.fetch_add(1, Ordering::SeqCst);
        }
    }
}

fn is_pending(namespace: Namespace) -> bool {
    matches!(
        namespace,
        Namespace::VectorInsertPending
            | Namespace::VectorDeletePending
            | Namespace::FtsIndexPending
            | Namespace::FtsDeletePending
    )
}

fn rejected() -> LiteError {
    LiteError::Storage {
        detail: "outbound storage rejection".into(),
    }
}

#[async_trait]
impl StorageEngine for InterruptedStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        if matches!(
            ns,
            Namespace::VectorInsertPending
                | Namespace::VectorDeletePending
                | Namespace::FtsIndexPending
                | Namespace::FtsDeletePending
        ) && self.pause_pending_get.swap(false, Ordering::SeqCst)
        {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if self.unreadable.load(Ordering::SeqCst) {
            return Err(rejected());
        }
        if is_pending(ns) && self.panic_pending_get.swap(false, Ordering::SeqCst) {
            panic!("pending lookup task interrupted");
        }
        let value = self.inner.get(ns, key).await?;
        if is_pending(ns) && self.delete_after_pending_get.swap(false, Ordering::SeqCst) {
            self.inner.delete(ns, key).await?;
        }
        Ok(value)
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        if is_pending(ns) {
            self.count_calls.fetch_add(1, Ordering::SeqCst);
        }
        self.inner.count(ns).await
    }
    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        self.record_payload_scan(ns);
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
            .await
    }

    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.record_payload_scan(ns);
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_payload_scan(ns);
        self.inner.scan_range(ns, start, limit).await
    }
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        if is_pending(ns) {
            self.key_scans.fetch_add(1, Ordering::SeqCst);
            self.key_scan_limit.fetch_max(limit, Ordering::SeqCst);
        }
        self.inner.scan_keys_range(ns, start, end, limit).await
    }
    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.record_payload_scan(ns);
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let mode = self.mode.swap(0, Ordering::SeqCst);
        if mode == 6 {
            panic!("pending mutation task interrupted before commit");
        }
        if mode == 1 {
            return Err(rejected());
        }
        if mode == 3 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        self.inner.batch_write(ops).await?;
        if mode == 7 {
            panic!("pending mutation task interrupted after commit");
        }
        if mode == 4 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        if mode == 5 {
            self.unreadable.store(true, Ordering::SeqCst);
        }
        if mode == 2 || mode == 5 {
            return Err(rejected());
        }
        Ok(())
    }
}
