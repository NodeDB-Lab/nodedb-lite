// SPDX-License-Identifier: Apache-2.0

//! Storage that fails or pauses source batches on demand, for the prepared
//! spatial and sparse unit tests.

use std::sync::atomic::{AtomicBool, Ordering};

use async_trait::async_trait;
use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{KvPair, PrefixScan, StorageEngine, WriteOp};
use crate::storage::pagedb_storage::PagedbStorageMem;

use super::source::SOURCE_PREFIX;

/// In-memory storage that acts on the next batch write touching a source
/// row, a key under `prefix` in `ns`: `fail_next_source` refuses it before
/// it writes, and `pause_next_source` holds it until `source_release` is
/// notified.
pub(crate) struct SourceFaultStorage {
    inner: PagedbStorageMem,
    ns: Namespace,
    prefix: &'static [u8],
    pub(crate) fail_next_source: AtomicBool,
    pub(crate) pause_next_source: AtomicBool,
    pub(crate) source_entered: tokio::sync::Notify,
    pub(crate) source_release: tokio::sync::Notify,
}

impl SourceFaultStorage {
    /// Storage that acts on spatial source batches.
    pub(crate) async fn open() -> Self {
        Self::open_for(Namespace::Spatial, SOURCE_PREFIX).await
    }

    /// Storage that acts on batches touching a key under `prefix` in `ns`.
    pub(crate) async fn open_for(ns: Namespace, prefix: &'static [u8]) -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
            ns,
            prefix,
            fail_next_source: AtomicBool::new(false),
            pause_next_source: AtomicBool::new(false),
            source_entered: tokio::sync::Notify::new(),
            source_release: tokio::sync::Notify::new(),
        }
    }
}

#[async_trait]
impl StorageEngine for SourceFaultStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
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
    ) -> Result<PrefixScan, LiteError> {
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
        let touches_source = ops.iter().any(|op| match op {
            WriteOp::Put { ns, key, .. } | WriteOp::Delete { ns, key } => {
                *ns == self.ns && key.starts_with(self.prefix)
            }
        });
        if touches_source {
            if self.pause_next_source.swap(false, Ordering::SeqCst) {
                self.source_entered.notify_one();
                self.source_release.notified().await;
            }
            if self.fail_next_source.swap(false, Ordering::SeqCst) {
                return Err(LiteError::Storage {
                    detail: "injected source write error".into(),
                });
            }
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}
