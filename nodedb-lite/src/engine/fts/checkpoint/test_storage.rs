// SPDX-License-Identifier: Apache-2.0

//! Native KV storage with the optional segment capability hidden.

use std::collections::HashMap;
use std::sync::{
    Mutex,
    atomic::{AtomicUsize, Ordering},
};

use crate::storage::engine::{KvPair, StorageEngine, WriteOp};
use crate::{PagedbStorageMem, error::LiteError};
use nodedb_types::Namespace;

pub(super) struct KvOnly {
    pub(super) inner: PagedbStorageMem,
    pub(super) reads: Mutex<HashMap<Vec<u8>, usize>>,
    pub(super) pages: AtomicUsize,
}

impl KvOnly {
    pub(super) async fn new() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            reads: Mutex::new(HashMap::new()),
            pages: AtomicUsize::new(0),
        }
    }
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StorageEngine for KvOnly {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        *self.reads.lock().unwrap().entry(key.to_vec()).or_default() += 1;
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
        panic!("checkpoint must scan bounded keys without payloads")
    }
    async fn scan_prefix(&self, _: Namespace, _: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        panic!("checkpoint must scan bounded keys without payloads")
    }
    async fn scan_range(&self, _: Namespace, _: &[u8], _: usize) -> Result<Vec<KvPair>, LiteError> {
        panic!("checkpoint must scan bounded keys without payloads")
    }
    async fn scan_range_bounded(
        &self,
        _: Namespace,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
        _: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        panic!("checkpoint must scan bounded keys without payloads")
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}
