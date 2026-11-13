// SPDX-License-Identifier: Apache-2.0

//! Controlled atomic-write outcomes for sequence durability tests.

use std::sync::{
    Arc,
    atomic::{AtomicBool, AtomicU8, Ordering},
};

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

pub(super) struct ControlledStorage {
    pub(super) inner: Arc<PagedbStorageMem>,
    pub(super) mode: AtomicU8,
    pub(super) unreadable: AtomicBool,
    pub(super) entered: Notify,
    pub(super) release: Notify,
}

impl ControlledStorage {
    pub(super) async fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Arc::new(PagedbStorageMem::open_in_memory().await.unwrap()),
            mode: AtomicU8::new(0),
            unreadable: AtomicBool::new(false),
            entered: Notify::new(),
            release: Notify::new(),
        })
    }
}

fn injected() -> LiteError {
    LiteError::Storage {
        detail: "controlled stream storage error".into(),
    }
}

#[async_trait]
impl StorageEngine for ControlledStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        if self.unreadable.load(Ordering::SeqCst) {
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

    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.inner.scan_keys_range(ns, start, end, limit).await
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

    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }

    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let mode = self.mode.swap(0, Ordering::SeqCst);
        match mode {
            1 => return Err(injected()),
            4 => {
                self.entered.notify_one();
                self.release.notified().await;
            }
            6 => panic!("controlled stream storage panic before commit"),
            5 => {
                self.inner.batch_write(&ops[..1]).await?;
                return Err(injected());
            }
            _ => {}
        }
        self.inner.batch_write(ops).await?;
        if mode == 7 {
            panic!("controlled stream storage panic after commit");
        }
        if mode == 3 {
            self.unreadable.store(true, Ordering::SeqCst);
        }
        if mode == 2 || mode == 3 {
            return Err(injected());
        }
        Ok(())
    }
}
