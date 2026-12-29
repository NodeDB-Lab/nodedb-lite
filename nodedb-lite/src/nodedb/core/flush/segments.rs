// SPDX-License-Identifier: Apache-2.0

//! Persist vector payloads and graph adjacency segments.

#[cfg(feature = "vector")]
use super::indexes::{VectorFlushCapture, VectorFlushKind};
#[cfg(feature = "vector")]
use crate::engine::vector::VectorState;
#[cfg(all(not(target_arch = "wasm32"), feature = "vector"))]
use crate::engine::vector::segment::segment_payload;
use crate::storage::engine::StorageEngine;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::error::NodeDbError;
use nodedb_types::error::NodeDbResult;

/// Write stamp-addressed vector segments during Phase 2 (no `admit_exclusive`).
/// Any item whose `key_epoch` advances during Phase 2 is marked `invalidated` so
/// Phase 3 leaves its newer config/head intact and drains the unused segment.
#[cfg(feature = "vector")]
pub(super) async fn write_vector_backings<S: StorageEngine>(
    storage: &S,
    state: &VectorState<S>,
    capture: &mut VectorFlushCapture,
) -> NodeDbResult<()> {
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(ext) = storage.as_vector_segment_ext() {
        for item in &mut capture.items {
            let VectorFlushKind::Checkpoint { prepared, .. } = &mut item.kind else {
                continue;
            };
            let Some(name) = prepared.backing_name.clone() else {
                continue;
            };
            let sources = std::mem::take(&mut prepared.sources);
            let payload = match segment_payload(storage, &item.key, sources).await {
                Ok(payload) => payload,
                Err(error) => {
                    if state.key_epoch(&item.key) != item.epoch {
                        item.invalidated = true;
                        continue;
                    }
                    return Err(error.into());
                }
            };
            if state.key_epoch(&item.key) != item.epoch {
                item.invalidated = true;
                continue;
            }
            if let Some(op) = crate::engine::vector::segment_retire::write(
                storage, ext, &item.key, &name, payload,
            )
            .await?
            {
                prepared.ops.push(op);
            }
        }
    }
    #[cfg(target_arch = "wasm32")]
    let _ = (storage, state, capture);
    Ok(())
}

/// Delete the segments of `keys` that no committed head references, and the segments of dropped indexes.
///
/// Call it after the batch that carries the ledger ops of [`write_vector_backings`].
#[cfg(all(not(target_arch = "wasm32"), feature = "vector"))]
pub(super) async fn retire_vector_backings<S: StorageEngine>(
    storage: &S,
    keys: &[crate::engine::vector::VectorIndexKey],
    drain_dropped: bool,
) -> NodeDbResult<()> {
    if let Some(ext) = storage.as_vector_segment_ext() {
        for key in keys {
            crate::engine::vector::segment_retire::drain(storage, ext, key).await?;
        }
        if drain_dropped {
            crate::engine::vector::segment_retire::drain_dropped(storage, ext).await?;
        }
    }
    Ok(())
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) async fn write_csr_segments<S: StorageEngine>(
    storage: &S,
    dirty: &[(String, Vec<u8>, u64)],
    removed: &[(String, u64)],
) -> NodeDbResult<()> {
    if let Some(ext) = storage.as_graph_segment_ext() {
        for (name, checkpoint, _) in dirty {
            ext.write_graph_segment(name, checkpoint)
                .await
                .map_err(NodeDbError::from)?;
        }
        for (name, _) in removed {
            ext.delete_graph_segment(name)
                .await
                .map_err(NodeDbError::from)?;
        }
    }
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::engine::vector::{
        VectorIndexKey,
        checkpoint::{backing_name, decode_checkpoint},
    };
    use crate::{
        PagedbStorageMem,
        config::LiteConfig,
        engine::vector::pagedb_backing::PagedbBacking,
        error::LiteError,
        nodedb::NodeDbLite,
        storage::{
            engine::{KvPair, WriteOp},
            graph_segment_ext::GraphSegmentExt,
            vector_segment_ext::VectorSegmentExt,
        },
    };
    use async_trait::async_trait;
    use nodedb_client::{NodeDb, NodeDbGraph};
    use nodedb_types::{Namespace, id::NodeId};
    use std::sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    };

    const VECTOR_WRITE: u8 = 1;
    const GRAPH_WRITE: u8 = 2;
    const VECTOR_READ: u8 = 3;
    const FTS_WRITE: u8 = 4;
    const SPATIAL_WRITE: u8 = 5;

    struct InjectedStorage {
        inner: PagedbStorageMem,
        mode: Arc<AtomicU8>,
    }

    fn injected(operation: &str) -> LiteError {
        LiteError::Storage {
            detail: format!("injected {operation} error"),
        }
    }

    #[async_trait]
    impl StorageEngine for InjectedStorage {
        async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
            self.inner.get(ns, key).await
        }
        async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
            match (self.mode.load(Ordering::Relaxed), ns) {
                (FTS_WRITE, Namespace::FtsDeletePending) => {
                    return Err(injected("fts outbound write"));
                }
                (SPATIAL_WRITE, Namespace::SpatialDeletePending) => {
                    return Err(injected("spatial outbound write"));
                }
                _ => {}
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
            if self.mode.load(Ordering::Relaxed) == VECTOR_READ
                && ns == Namespace::Vector
                && prefix.starts_with(b"vr:")
            {
                return Err(injected("durable vector read"));
            }
            self.inner
                .scan_prefix_from_budgeted(ns, prefix, after_key, max_records, max_bytes)
                .await
        }

        async fn scan_prefix(
            &self,
            ns: Namespace,
            prefix: &[u8],
        ) -> Result<Vec<KvPair>, LiteError> {
            if self.mode.load(Ordering::Relaxed) == VECTOR_READ
                && ns == Namespace::Vector
                && prefix.starts_with(b"vr:")
            {
                return Err(injected("durable vector read"));
            }
            self.inner.scan_prefix(ns, prefix).await
        }
        /// Outbound queues stage their entries through one batch write, so
        /// the fault lands on a batch that writes a pending namespace.
        async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
            let mode = self.mode.load(Ordering::Relaxed);
            for op in ops {
                if let WriteOp::Put { ns, .. } = op {
                    match (mode, *ns) {
                        (FTS_WRITE, Namespace::FtsDeletePending) => {
                            return Err(injected("fts outbound write"));
                        }
                        (SPATIAL_WRITE, Namespace::SpatialDeletePending) => {
                            return Err(injected("spatial outbound write"));
                        }
                        _ => {}
                    }
                }
            }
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
        fn as_vector_segment_ext(&self) -> Option<&dyn VectorSegmentExt> {
            Some(self)
        }
        fn as_graph_segment_ext(&self) -> Option<&dyn GraphSegmentExt> {
            Some(self)
        }
    }

    #[async_trait]
    impl VectorSegmentExt for InjectedStorage {
        async fn write_vector_segment(
            &self,
            name: &str,
            dim: usize,
            vectors: &[Vec<f32>],
            ids: &[u64],
        ) -> Result<(), LiteError> {
            if self.mode.load(Ordering::Relaxed) == VECTOR_WRITE {
                return Err(injected("vector segment write"));
            }
            self.inner
                .write_vector_segment(name, dim, vectors, ids)
                .await
        }
        async fn open_vector_segment(
            &self,
            name: &str,
        ) -> Result<Option<PagedbBacking>, LiteError> {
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

    #[async_trait]
    impl GraphSegmentExt for InjectedStorage {
        async fn write_graph_segment(&self, name: &str, bytes: &[u8]) -> Result<(), LiteError> {
            if self.mode.load(Ordering::Relaxed) == GRAPH_WRITE {
                return Err(injected("graph segment write"));
            }
            self.inner.write_graph_segment(name, bytes).await
        }
        async fn open_graph_segment(&self, name: &str) -> Result<Option<Box<[u8]>>, LiteError> {
            self.inner.open_graph_segment(name).await
        }
        async fn open_graph_segment_in(
            &self,
            pin: &crate::storage::pinned_read::PinnedRead,
            name: &str,
        ) -> Result<Option<Box<[u8]>>, LiteError> {
            self.inner.open_graph_segment_in(pin, name).await
        }
        async fn delete_graph_segment(&self, name: &str) -> Result<(), LiteError> {
            self.inner.delete_graph_segment(name).await
        }
    }

    async fn open() -> (Arc<NodeDbLite<InjectedStorage>>, Arc<AtomicU8>) {
        let mode = Arc::new(AtomicU8::new(0));
        let storage = InjectedStorage {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            mode: Arc::clone(&mode),
        };
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                auto_compact_ms: 0,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        (db, mode)
    }

    #[tokio::test]
    async fn flush_reports_segment_and_durable_read_errors_and_retries() {
        for (mode_value, expected) in [
            (VECTOR_WRITE, "vector segment write"),
            (GRAPH_WRITE, "graph segment write"),
            (VECTOR_READ, "durable vector read"),
        ] {
            let (db, mode) = open().await;
            db.vector_insert("vectors", "a", &[1.0, 2.0], None)
                .await
                .unwrap();
            db.graph_insert_edge(
                "graph",
                &NodeId::try_new("a").unwrap(),
                &NodeId::try_new("b").unwrap(),
                "LINK",
                None,
            )
            .await
            .unwrap();
            mode.store(mode_value, Ordering::Relaxed);
            assert!(db.flush().await.unwrap_err().to_string().contains(expected));
            mode.store(0, Ordering::Relaxed);
            db.flush().await.unwrap();
            let key = VectorIndexKey::new("vectors", "");
            let raw_key = key.checkpoint_key().unwrap();
            let envelope = db
                .storage
                .get(Namespace::Vector, &raw_key)
                .await
                .unwrap()
                .unwrap();
            let checkpoint = decode_checkpoint(&raw_key, &envelope).unwrap();
            let name = backing_name(&key, &checkpoint.stamp).unwrap();
            assert!(
                db.storage
                    .inner
                    .open_vector_segment(&name)
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                db.storage
                    .inner
                    .open_graph_segment("graph")
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[tokio::test]
    async fn flush_reports_missing_bound_rows() {
        let (db, _) = open().await;
        db.vector_insert("vectors", "a", &[1.0, 2.0], None)
            .await
            .unwrap();
        crate::engine::vector::durable::remove(
            &db.storage.inner,
            &VectorIndexKey::new("vectors", ""),
            "a",
        )
        .await
        .unwrap();
        let error = db.flush().await.unwrap_err();
        assert!(error.to_string().contains("no durable row"));
    }

    #[tokio::test]
    async fn flush_reports_outbound_staging_errors() {
        for (mode_value, expected) in [
            (FTS_WRITE, "fts outbound write"),
            (SPATIAL_WRITE, "spatial outbound write"),
        ] {
            let (db, mode) = open().await;
            if mode_value == FTS_WRITE {
                db.fts_outbound
                    .as_ref()
                    .unwrap()
                    .stage_delete("docs", "a")
                    .unwrap();
            } else {
                db.spatial_outbound
                    .as_ref()
                    .unwrap()
                    .stage_delete("places", "location", "a");
            }
            mode.store(mode_value, Ordering::Relaxed);
            assert!(db.flush().await.unwrap_err().to_string().contains(expected));
        }
    }
}
