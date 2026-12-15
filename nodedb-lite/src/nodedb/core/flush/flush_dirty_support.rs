// SPDX-License-Identifier: Apache-2.0

//! Shared counting storage wrapper for selective dirty flush tests.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use async_trait::async_trait;
use nodedb_types::Namespace;
use tokio::sync::Notify;

use crate::engine::vector::pagedb_backing::PagedbBacking;
use crate::error::LiteError;
use crate::storage::engine::{KvPair, PrefixScan, StorageEngine, WriteOp};
use crate::storage::fts_segment_ext::FtsSegmentExt;
use crate::storage::graph_segment_ext::GraphSegmentExt;
use crate::storage::pinned_read::PinnedRead;
use crate::storage::spatial_segment_ext::{SpatialSegmentExt, SpatialSegmentWrite};
use crate::storage::vector_segment_ext::VectorSegmentExt;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

#[derive(Default)]
pub(super) struct FlushCounters {
    pub(super) graph_writes: AtomicUsize,
    pub(super) graph_write_names: std::sync::Mutex<Vec<String>>,
    pub(super) graph_deletes: AtomicUsize,
    pub(super) vector_writes: AtomicUsize,
    pub(super) fts_writes: AtomicUsize,
    pub(super) fts_deletes: AtomicUsize,
    pub(super) spatial_writes: AtomicUsize,
    pub(super) crdt_delta_scans: AtomicUsize,
    pub(super) pause_next_graph_write: AtomicBool,
    pub(super) graph_write_entered: Notify,
    pub(super) graph_write_release: Notify,
}

impl FlushCounters {
    pub(super) fn reset(&self) {
        self.graph_writes.store(0, Ordering::SeqCst);
        self.graph_write_names.lock().unwrap().clear();
        self.graph_deletes.store(0, Ordering::SeqCst);
        self.vector_writes.store(0, Ordering::SeqCst);
        self.fts_writes.store(0, Ordering::SeqCst);
        self.fts_deletes.store(0, Ordering::SeqCst);
        self.spatial_writes.store(0, Ordering::SeqCst);
        self.crdt_delta_scans.store(0, Ordering::SeqCst);
    }
}

pub(super) struct CountingStorage {
    inner: PagedbStorageMem,
    counters: Arc<FlushCounters>,
}

#[async_trait]
impl StorageEngine for CountingStorage {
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
        if ns == Namespace::Crdt && prefix == b"delta:" {
            self.counters
                .crdt_delta_scans
                .fetch_add(1, Ordering::SeqCst);
        }
        self.inner.scan_prefix(ns, prefix).await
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
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        self.inner.batch_write(ops).await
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
    fn as_graph_segment_ext(&self) -> Option<&dyn GraphSegmentExt> {
        Some(self)
    }
    fn as_vector_segment_ext(&self) -> Option<&dyn VectorSegmentExt> {
        Some(self)
    }
    fn as_fts_segment_ext(&self) -> Option<&dyn FtsSegmentExt> {
        Some(self)
    }
    fn as_spatial_segment_ext(&self) -> Option<&dyn SpatialSegmentExt> {
        Some(self)
    }
}

#[async_trait]
impl GraphSegmentExt for CountingStorage {
    async fn write_graph_segment(&self, name: &str, bytes: &[u8]) -> Result<(), LiteError> {
        if self
            .counters
            .pause_next_graph_write
            .swap(false, Ordering::SeqCst)
        {
            self.counters.graph_write_entered.notify_one();
            self.counters.graph_write_release.notified().await;
        }
        self.counters.graph_writes.fetch_add(1, Ordering::SeqCst);
        self.counters
            .graph_write_names
            .lock()
            .unwrap()
            .push(name.to_owned());
        self.inner.write_graph_segment(name, bytes).await
    }
    async fn open_graph_segment(&self, name: &str) -> Result<Option<Box<[u8]>>, LiteError> {
        self.inner.open_graph_segment(name).await
    }
    async fn open_graph_segment_in(
        &self,
        pin: &PinnedRead,
        name: &str,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        self.inner.open_graph_segment_in(pin, name).await
    }
    async fn delete_graph_segment(&self, name: &str) -> Result<(), LiteError> {
        self.counters.graph_deletes.fetch_add(1, Ordering::SeqCst);
        self.inner.delete_graph_segment(name).await
    }
}

#[async_trait]
impl VectorSegmentExt for CountingStorage {
    async fn write_vector_segment(
        &self,
        name: &str,
        dim: usize,
        vectors: &[Vec<f32>],
        ids: &[u64],
    ) -> Result<(), LiteError> {
        self.counters.vector_writes.fetch_add(1, Ordering::SeqCst);
        self.inner
            .write_vector_segment(name, dim, vectors, ids)
            .await
    }
    async fn open_vector_segment(&self, name: &str) -> Result<Option<PagedbBacking>, LiteError> {
        self.inner.open_vector_segment(name).await
    }
    async fn open_vector_segment_in(
        &self,
        pin: &PinnedRead,
        name: &str,
    ) -> Result<Option<PagedbBacking>, LiteError> {
        self.inner.open_vector_segment_in(pin, name).await
    }
    async fn delete_vector_segment(&self, name: &str) -> Result<(), LiteError> {
        self.inner.delete_vector_segment(name).await
    }
}

#[async_trait]
impl FtsSegmentExt for CountingStorage {
    async fn write_fts_segment(&self, index_key: &str, bytes: &[u8]) -> Result<(), LiteError> {
        self.counters.fts_writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write_fts_segment(index_key, bytes).await
    }
    async fn open_fts_segment(&self, index_key: &str) -> Result<Option<Box<[u8]>>, LiteError> {
        self.inner.open_fts_segment(index_key).await
    }
    async fn open_fts_segment_in(
        &self,
        pin: &PinnedRead,
        index_key: &str,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        self.inner.open_fts_segment_in(pin, index_key).await
    }
    async fn delete_fts_segment(&self, index_key: &str) -> Result<(), LiteError> {
        self.counters.fts_deletes.fetch_add(1, Ordering::SeqCst);
        self.inner.delete_fts_segment(index_key).await
    }
    async fn list_fts_segments(&self, prefix: &str) -> Result<Vec<String>, LiteError> {
        self.inner.list_fts_segments(prefix).await
    }
}

#[async_trait]
impl SpatialSegmentExt for CountingStorage {
    async fn write_spatial_checkpoint(
        &self,
        trees: &[SpatialSegmentWrite<'_>],
        ops: &[WriteOp],
    ) -> Result<(), LiteError> {
        self.counters
            .spatial_writes
            .fetch_add(trees.len(), Ordering::SeqCst);
        self.inner.write_spatial_checkpoint(trees, ops).await
    }
    async fn write_spatial_segment(
        &self,
        collection: &str,
        field: &str,
        bytes: &[u8],
    ) -> Result<(), LiteError> {
        self.counters.spatial_writes.fetch_add(1, Ordering::SeqCst);
        self.inner
            .write_spatial_segment(collection, field, bytes)
            .await
    }
    async fn open_spatial_segment(
        &self,
        collection: &str,
        field: &str,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        self.inner.open_spatial_segment(collection, field).await
    }
    async fn open_spatial_segment_in(
        &self,
        pin: &PinnedRead,
        collection: &str,
        field: &str,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        self.inner
            .open_spatial_segment_in(pin, collection, field)
            .await
    }
    async fn delete_spatial_segment(&self, collection: &str, field: &str) -> Result<(), LiteError> {
        self.inner.delete_spatial_segment(collection, field).await
    }
}

pub(super) async fn open_counting() -> (Arc<NodeDbLite<CountingStorage>>, Arc<FlushCounters>) {
    let counters = Arc::new(FlushCounters::default());
    let storage = CountingStorage {
        inner: PagedbStorageMem::open_in_memory().await.unwrap(),
        counters: Arc::clone(&counters),
    };
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            auto_compact_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    (db, counters)
}
