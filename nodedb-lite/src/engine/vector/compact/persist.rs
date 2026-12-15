// SPDX-License-Identifier: Apache-2.0

//! Persist compacted graph heads, so a reopen loads them without a rebuild.
//!
//! The order follows flush. Each new segment is durable before the batch
//! that commits a head naming it. One batch then commits every head, config,
//! sidecar record, segment ledger op, and the caller's id-map and span rows.
//! Segments no head references go after that batch, through the segment
//! ledger. A crash before the batch leaves every previous head current.

use super::run::VectorCompaction;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::{StorageEngine, WriteOp};

impl<S: StorageEngine> VectorCompaction<S> {
    /// Commit every compacted head with `metadata`, then retire superseded segments.
    ///
    /// `metadata` holds the id-map and span rows of every index, captured after this compaction.
    /// Returns the soft-deleted nodes removed.
    pub(crate) async fn persist(mut self, metadata: Vec<WriteOp>) -> Result<usize, LiteError> {
        if self.jobs.is_empty() {
            return Ok(self.removed);
        }
        let storage = std::sync::Arc::clone(&self.state.storage);
        let mut ops = metadata;
        #[cfg(not(target_arch = "wasm32"))]
        self.write_segments(storage.as_ref(), &mut ops).await?;
        for job in &mut self.jobs {
            ops.append(&mut job.prepared.ops);
            ops.push(job.sidecar.clone());
        }
        let meta_epoch = self.state.metadata_epoch();
        let job_epochs: Vec<_> = self
            .jobs
            .iter()
            .map(|job| {
                (
                    job.key.clone(),
                    job.prepared.stamp.clone(),
                    self.state.key_epoch(&job.key),
                )
            })
            .collect();
        storage.batch_write(&ops).await?;
        for (key, stamp, ep) in job_epochs {
            self.state.record_flushed_if_epoch(&key, stamp, ep);
        }
        self.state.clear_metadata_dirty_if_epoch(meta_epoch);
        if let Some(snapshots) = self.state.snapshots.get() {
            for job in &self.jobs {
                snapshots.bump_structural(job.key.collection());
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(ext) = storage.as_vector_segment_ext() {
            for job in &self.jobs {
                crate::engine::vector::segment_retire::drain(storage.as_ref(), ext, &job.key)
                    .await?;
            }
            crate::engine::vector::segment_retire::drain_dropped(storage.as_ref(), ext).await?;
        }
        {
            let mut indices = self.state.hnsw_indices.lock_or_recover();
            for job in self.jobs.iter().filter(|job| job.evict) {
                super::run::evict(&self.state, &mut indices, &job.key);
            }
        }
        Ok(self.removed)
    }

    /// Write the segment each compacted head names, and stage its ledger op in `ops`.
    #[cfg(not(target_arch = "wasm32"))]
    async fn write_segments(
        &mut self,
        storage: &S,
        ops: &mut Vec<WriteOp>,
    ) -> Result<(), LiteError> {
        let Some(ext) = storage.as_vector_segment_ext() else {
            return Ok(());
        };
        for job in &mut self.jobs {
            let Some(name) = job.prepared.backing_name.clone() else {
                continue;
            };
            let sources = std::mem::take(&mut job.prepared.sources);
            let payload =
                crate::engine::vector::segment::segment_payload(storage, &job.key, sources).await?;
            if let Some(op) =
                crate::engine::vector::segment_retire::write(storage, ext, &job.key, &name, payload)
                    .await?
            {
                ops.push(op);
            }
        }
        Ok(())
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use crate::engine::vector::VectorIndexKey;
    use crate::engine::vector::checkpoint::{backing_name, decode_checkpoint};
    use crate::engine::vector::compact::VectorCompaction;
    use crate::engine::vector::segment::doc_fingerprint;
    use crate::nodedb::LockExt;
    use crate::storage::engine::StorageEngine;
    use crate::storage::vector_segment_ext::VectorSegmentExt;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
    use nodedb_client::NodeDb;
    use nodedb_types::Namespace;
    use std::sync::Arc;

    async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                auto_compact_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap()
    }

    async fn head(
        db: &NodeDbLite<PagedbStorageMem>,
        key: &VectorIndexKey,
    ) -> crate::engine::vector::checkpoint::StoredGraphCheckpoint {
        let raw = key.checkpoint_key().unwrap();
        let envelope = db
            .storage
            .get(Namespace::Vector, &raw)
            .await
            .unwrap()
            .unwrap();
        decode_checkpoint(&raw, &envelope).unwrap()
    }

    /// The compacted head, its segment and its bindings hold the live documents only.
    /// The superseded segment is gone, and a load of the head runs no rebuild.
    #[tokio::test]
    async fn compaction_persists_a_head_without_the_deleted_vector() {
        let db = open().await;
        let key = VectorIndexKey::new("vectors", "");
        for (id, x) in [("a", 1.0), ("b", 2.0), ("c", 3.0)] {
            db.vector_insert("vectors", id, &[x, 0.5], None)
                .await
                .unwrap();
        }
        db.vector_delete("vectors", "b").await.unwrap();
        db.flush().await.unwrap();
        let before = head(&db, &key).await;
        let old_segment = backing_name(&key, &before.stamp).unwrap();
        assert!(
            db.storage
                .open_vector_segment(&old_segment)
                .await
                .unwrap()
                .is_some()
        );

        let compaction = VectorCompaction::prepare(&db.vector_state).await.unwrap();
        assert_eq!(compaction.removed(), 1);
        let metadata = Vec::from(db.vector_metadata_ops().unwrap());
        assert_eq!(compaction.persist(metadata).await.unwrap(), 1);

        let after = head(&db, &key).await;
        assert_ne!(
            after.stamp, before.stamp,
            "the compacted graph has a new generation"
        );
        let mut bindings = after.bindings.clone();
        bindings.sort();
        assert_eq!(bindings, vec![("a".to_owned(), 0), ("c".to_owned(), 1)]);
        let segment = db
            .storage
            .open_vector_segment(&backing_name(&key, &after.stamp).unwrap())
            .await
            .unwrap()
            .unwrap();
        use nodedb_vector::segment_backing::VectorSegmentBacking;
        assert_eq!(
            segment.len(),
            2,
            "the segment holds no slot of the deleted vector"
        );
        assert_eq!(segment.get_surrogate(0), Some(doc_fingerprint("a")));
        assert_eq!(segment.get_surrogate(1), Some(doc_fingerprint("c")));
        assert!(
            db.storage
                .open_vector_segment(&old_segment)
                .await
                .unwrap()
                .is_none(),
            "the superseded segment is retired"
        );
        assert!(
            db.storage
                .get(Namespace::Vector, &key.segment_ledger_key().unwrap())
                .await
                .unwrap()
                .is_none()
        );

        let config = db
            .vector_state
            .index_configs
            .lock_or_recover()
            .get(&key)
            .cloned()
            .unwrap();
        let loaded = crate::engine::vector::load::restore_index(
            db.storage.as_ref(),
            &key,
            config.clone(),
            true,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            loaded.config.graph_generation, config.graph_generation,
            "a rebuild assigns a new generation; the stored head loads as it is"
        );
        assert_eq!(loaded.index.len(), 2);
        assert_eq!(loaded.ids.node("c"), Some(1));

        let again = VectorCompaction::prepare(&db.vector_state).await.unwrap();
        assert!(again.is_empty());
        assert_eq!(again.removed(), 0);
    }

    /// An index evicted to storage is compacted, persisted, and stays out of memory.
    #[tokio::test]
    async fn an_evicted_index_is_compacted_and_evicted_again() {
        let db = open().await;
        let key = VectorIndexKey::new("cold", "");
        for (id, x) in [("a", 1.0), ("b", 2.0)] {
            db.vector_insert("cold", id, &[x, 0.5], None).await.unwrap();
        }
        db.vector_delete("cold", "a").await.unwrap();
        db.flush().await.unwrap();
        assert_eq!(db.evict_collections(1).await.unwrap(), 1);
        assert!(
            !db.vector_state
                .hnsw_indices
                .lock_or_recover()
                .contains_key(&key)
        );

        let compaction = VectorCompaction::prepare(&db.vector_state).await.unwrap();
        let metadata = Vec::from(db.vector_metadata_ops().unwrap());
        assert_eq!(compaction.persist(metadata).await.unwrap(), 1);
        assert!(
            !db.vector_state
                .hnsw_indices
                .lock_or_recover()
                .contains_key(&key)
        );
        assert!(db.vector_state.evicted.lock_or_recover().contains(&key));
        assert_eq!(head(&db, &key).await.bindings, vec![("b".to_owned(), 0)]);
        let hits = db
            .vector_search("cold", &[2.0, 0.5], 5, None, None)
            .await
            .unwrap();
        assert_eq!(
            hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
            ["b"]
        );
    }
}
