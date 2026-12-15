// SPDX-License-Identifier: Apache-2.0

//! Dirty-index tracking and epoch fencing for selective vector checkpoint flushes.

use std::sync::atomic::Ordering;

use crate::engine::vector::checkpoint::GraphStamp;
use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::nodedb::LockExt;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> VectorState<S> {
    /// Current mutation epoch for `key`.
    pub(crate) fn key_epoch(&self, key: &VectorIndexKey) -> u64 {
        self.epochs.lock_or_recover().get(key).copied().unwrap_or(0)
    }

    /// Bump the mutation epoch for `key` and mark global vector metadata dirty.
    pub(crate) fn mark_key_mutated(&self, key: &VectorIndexKey) {
        {
            let mut epochs = self.epochs.lock_or_recover();
            let ep = epochs.entry(key.clone()).or_insert(0);
            *ep = ep.wrapping_add(1);
        }
        self.removed_vectors.lock_or_recover().remove(key);
        self.mark_metadata_dirty();
    }

    /// Mark global vector metadata (`META_HNSW_COLLECTIONS`, `hnsw_id_map`, `VECTOR_SPANS_KEY`) dirty.
    pub(crate) fn mark_metadata_dirty(&self) {
        self.metadata_epoch.fetch_add(1, Ordering::AcqRel);
        self.metadata_dirty.store(true, Ordering::Release);
    }

    /// Current global vector metadata epoch.
    pub(crate) fn metadata_epoch(&self) -> u64 {
        self.metadata_epoch.load(Ordering::Acquire)
    }

    /// Clear `metadata_dirty` only if `metadata_epoch` still equals `captured`.
    pub(crate) fn clear_metadata_dirty_if_epoch(&self, captured: u64) {
        if self.metadata_epoch.load(Ordering::Acquire) == captured {
            self.metadata_dirty.store(false, Ordering::Release);
        }
    }

    /// Record that `key` has been persisted at `stamp` (epoch-fenced).
    pub(crate) fn record_flushed_if_epoch(
        &self,
        key: &VectorIndexKey,
        stamp: GraphStamp,
        captured_epoch: u64,
    ) -> bool {
        if self.key_epoch(key) != captured_epoch {
            return false;
        }
        self.flushed_stamps
            .lock_or_recover()
            .insert(key.clone(), stamp);
        self.removed_vectors.lock_or_recover().remove(key);
        true
    }

    /// Record that `key` was dropped and its segments/metadata need draining.
    pub(crate) fn mark_key_removed(&self, key: &VectorIndexKey) {
        {
            let mut epochs = self.epochs.lock_or_recover();
            let ep = epochs.entry(key.clone()).or_insert(0);
            *ep = ep.wrapping_add(1);
        }
        self.flushed_stamps.lock_or_recover().remove(key);
        self.removed_vectors.lock_or_recover().insert(key.clone());
        self.mark_metadata_dirty();
    }

    /// Clear a removed key marker if its epoch has not changed since capture.
    pub(crate) fn clear_removed_if_epoch(&self, key: &VectorIndexKey, captured_epoch: u64) {
        if self.key_epoch(key) == captured_epoch {
            self.removed_vectors.lock_or_recover().remove(key);
        }
    }

    /// Remove `key` from all in-memory maps and mark it removed if it existed.
    /// Returns `(existed, replaced_index, replaced_sidecar, replaced_memory)` so
    /// callers can drop heavy state outside the reader gate.
    pub(crate) fn drop_index_in_memory(
        &self,
        key: &VectorIndexKey,
    ) -> (
        bool,
        Option<crate::engine::vector::HnswIndex>,
        Option<nodedb_vector::rerank::CodecSidecar>,
        Option<crate::engine::vector::prepared_source::RetainedVectorMemory>,
    ) {
        let existed;
        let replaced_index;
        let replaced_sidecar;
        let replaced_memory;
        {
            let mut indices = self.hnsw_indices.lock_or_recover();
            replaced_index = indices.remove(key);
            let was_resident = replaced_index.is_some();
            let was_evicted = self.evicted.lock_or_recover().remove(key);
            self.cold_tombstones.lock_or_recover().remove(key);
            let was_unloadable = self.unloadable.lock_or_recover().remove(key);
            self.vector_id_map.lock_or_recover().remove_index(key);
            self.node_spans.lock_or_recover().forget_index(key);
            let had_config = self.index_configs.lock_or_recover().remove(key).is_some();
            self.graph_revisions.lock_or_recover().remove(key);
            let had_primary = self
                .per_index_config
                .lock_or_recover()
                .remove(key)
                .is_some();
            replaced_sidecar = self.codec_sidecars.lock_or_recover().remove(key);
            self.sidecar_revisions.lock_or_recover().remove(key);
            replaced_memory = self.prepared_memory.lock_or_recover().remove(key);
            existed = was_resident || was_evicted || was_unloadable || had_config || had_primary;
        }
        if existed {
            self.mark_key_removed(key);
            if let Some(snapshots) = self.snapshots.get() {
                snapshots.bump_structural(key.collection());
            }
        }
        (existed, replaced_index, replaced_sidecar, replaced_memory)
    }

    /// Resident index keys whose current `graph_revisions` stamp differs from `flushed_stamps`.
    pub(crate) fn dirty_keys(&self) -> Vec<(VectorIndexKey, u64)> {
        let indices = self.hnsw_indices.lock_or_recover();
        let revisions = self.graph_revisions.lock_or_recover();
        let flushed = self.flushed_stamps.lock_or_recover();
        let epochs = self.epochs.lock_or_recover();
        indices
            .keys()
            .filter(|key| {
                let current = revisions.get(*key);
                let prev = flushed.get(*key);
                current.is_none() || current != prev
            })
            .map(|key| (key.clone(), epochs.get(key).copied().unwrap_or(0)))
            .collect()
    }

    /// Whether any vector index checkpoint, removal, or metadata needs flushing.
    pub(crate) fn has_dirty(&self) -> bool {
        if self.metadata_dirty.load(Ordering::Acquire)
            || !self.removed_vectors.lock_or_recover().is_empty()
        {
            return true;
        }
        let indices = self.hnsw_indices.lock_or_recover();
        let revisions = self.graph_revisions.lock_or_recover();
        let flushed = self.flushed_stamps.lock_or_recover();
        indices.keys().any(|key| {
            let current = revisions.get(key);
            let prev = flushed.get(key);
            current.is_none() || current != prev
        })
    }
}
