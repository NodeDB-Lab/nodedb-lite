// SPDX-License-Identifier: Apache-2.0

//! KV-only checkpoint tests preserve backend fault and paging observations.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

use nodedb_types::Namespace;

use crate::storage::engine::{KvPair, StorageEngine, WriteOp};
use crate::{PagedbStorageMem, error::LiteError};

#[derive(Clone)]
pub(super) struct KvOnly {
    pub inner: PagedbStorageMem,
    pub fail: Arc<AtomicBool>,
    pub batches: Arc<AtomicUsize>,
    pub pages: Arc<AtomicUsize>,
}

impl KvOnly {
    pub async fn new() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            fail: Arc::new(AtomicBool::new(false)),
            batches: Arc::new(AtomicUsize::new(0)),
            pages: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StorageEngine for KvOnly {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        self.inner.get(ns, key).await
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        assert_eq!(limit, 128);
        self.pages.fetch_add(1, Ordering::Relaxed);
        self.inner.scan_keys_range(ns, start, end, limit).await
    }
    async fn scan_prefix_from_budgeted(
        &self,
        _: Namespace,
        _: &[u8],
        _: Option<&[u8]>,
        _: usize,
        _: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        panic!("checkpoint scans bounded keys only")
    }
    async fn scan_prefix(&self, _: Namespace, _: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        panic!("checkpoint scans bounded keys only")
    }
    async fn scan_range(&self, _: Namespace, _: &[u8], _: usize) -> Result<Vec<KvPair>, LiteError> {
        panic!("checkpoint scans bounded keys only")
    }
    async fn scan_range_bounded(
        &self,
        _: Namespace,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
        _: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        panic!("checkpoint scans bounded keys only")
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        self.batches.fetch_add(1, Ordering::Relaxed);
        if self.fail.load(Ordering::Relaxed) {
            return Err(LiteError::Storage {
                detail: "checkpoint batch rejected".to_owned(),
            });
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}
