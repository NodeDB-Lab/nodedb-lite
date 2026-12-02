// SPDX-License-Identifier: Apache-2.0

use crate::{
    PagedbStorageMem,
    engine::vector::pagedb_backing::PagedbBacking,
    error::LiteError,
    storage::{
        engine::{KvPair, PrefixScan, StorageEngine, WriteOp},
        vector_segment_ext::VectorSegmentExt,
    },
};
use nodedb_types::Namespace;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

#[derive(Clone)]
pub(super) struct ControlledStorage {
    pub inner: PagedbStorageMem,
    pub reject_backing: Arc<AtomicBool>,
    pub reject_config: Arc<AtomicBool>,
    pub reject_graph: Arc<AtomicBool>,
    /// Fails the next receipt-bearing batch that carries a vector config: one vector source commit.
    pub reject_source_commit: Arc<AtomicBool>,
}

impl ControlledStorage {
    pub async fn new() -> Self {
        Self {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            reject_backing: Arc::default(),
            reject_config: Arc::default(),
            reject_graph: Arc::default(),
            reject_source_commit: Arc::default(),
        }
    }
}

#[async_trait::async_trait]
impl StorageEngine for ControlledStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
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
    async fn scan_prefix_bounded(
        &self,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        self.inner.scan_prefix_bounded(ns, prefix, limit).await
    }
    async fn scan_prefix_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        self.inner
            .scan_prefix_budgeted(ns, prefix, max_records, max_bytes)
            .await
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
        let config = ops.iter().any(|op| matches!(op, WriteOp::Put { ns: Namespace::Vector, key, .. } if key.starts_with(b"vc:")));
        let graph = ops.iter().any(|op| matches!(op, WriteOp::Put { ns: Namespace::Vector, key, .. } if key.starts_with(b"hnsw:")));
        let receipt = ops.iter().any(|op| matches!(op, WriteOp::Put { ns: Namespace::Meta, key, .. } if key == b"source_commit_receipt"));
        if config && receipt && self.reject_source_commit.swap(false, Ordering::SeqCst) {
            return Err(LiteError::Storage {
                detail: "controlled vector source commit write error".into(),
            });
        }
        if (config && self.reject_config.swap(false, Ordering::SeqCst))
            || (graph && self.reject_graph.swap(false, Ordering::SeqCst))
        {
            return Err(LiteError::Storage {
                detail: "controlled vector checkpoint write error".into(),
            });
        }
        self.inner.batch_write(ops).await
    }
    fn as_vector_segment_ext(&self) -> Option<&dyn VectorSegmentExt> {
        Some(self)
    }
}

#[async_trait::async_trait]
impl VectorSegmentExt for ControlledStorage {
    async fn write_vector_segment(
        &self,
        name: &str,
        dim: usize,
        vectors: &[Vec<f32>],
        surrogates: &[u64],
    ) -> Result<(), LiteError> {
        if self.reject_backing.swap(false, Ordering::SeqCst) {
            return Err(LiteError::Storage {
                detail: "controlled vector backing write error".into(),
            });
        }
        self.inner
            .write_vector_segment(name, dim, vectors, surrogates)
            .await
    }
    async fn open_vector_segment(&self, name: &str) -> Result<Option<PagedbBacking>, LiteError> {
        self.inner.open_vector_segment(name).await
    }
    async fn open_vector_segment_in(
        &self,
        pin: &crate::storage::pinned_read::PinnedRead,
        name: &str,
    ) -> Result<Option<PagedbBacking>, LiteError> {
        self.inner.open_vector_segment_in(pin, name).await
    }
    async fn delete_vector_segment(&self, name: &str) -> Result<(), LiteError> {
        self.inner.delete_vector_segment(name).await
    }
}
