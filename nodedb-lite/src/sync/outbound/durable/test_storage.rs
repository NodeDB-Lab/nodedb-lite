//! Deterministic atomic-write pauses and outcome errors.

use crate::{
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::{KvPair, PrefixScan, StorageEngine, WriteOp},
        pagedb_storage::PagedbStorageMem,
    },
};
use nodedb_types::Namespace;
use std::sync::{
    Mutex,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::Notify;

#[derive(Clone, Copy)]
pub(crate) enum Interruption {
    Absent,
    Committed,
    Unknown,
    Pause,
}
pub(crate) struct InterruptedStorage {
    pub inner: PagedbStorageMem,
    pub next: Mutex<Option<Interruption>>,
    pub unreadable: AtomicBool,
    pub entered: Notify,
    pub resume: Notify,
}
impl InterruptedStorage {
    pub async fn new() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            next: Mutex::new(None),
            unreadable: AtomicBool::new(false),
            entered: Notify::new(),
            resume: Notify::new(),
        }
    }
    pub fn interrupt(&self, next: Interruption) {
        *self.next.lock_or_recover() = Some(next);
    }
}
fn injected() -> LiteError {
    LiteError::Storage {
        detail: "injected atomic storage error".into(),
    }
}
#[async_trait::async_trait]
impl StorageEngine for InterruptedStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        if self.unreadable.load(Ordering::Acquire) {
            return Err(injected());
        }
        self.inner.get(ns, key).await
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_prefix(&self, ns: Namespace, prefix: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix(ns, prefix).await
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
    async fn scan_prefix_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        records: usize,
        bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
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
        self.inner
            .scan_prefix_from_budgeted(ns, prefix, after, records, bytes)
            .await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let next = self.next.lock_or_recover().take();
        match next {
            Some(Interruption::Absent) => return Err(injected()),
            Some(Interruption::Pause) => {
                self.entered.notify_one();
                self.resume.notified().await;
            }
            Some(Interruption::Unknown) => {
                self.unreadable.store(true, Ordering::Release);
                return Err(injected());
            }
            _ => {}
        }
        self.inner.batch_write(ops).await?;
        if matches!(next, Some(Interruption::Committed)) {
            return Err(injected());
        }
        Ok(())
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
        self.inner.scan_range(ns, start, limit).await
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
}
