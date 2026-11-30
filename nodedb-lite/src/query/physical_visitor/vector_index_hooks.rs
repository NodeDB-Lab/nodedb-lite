// SPDX-License-Identifier: Apache-2.0

//! Publication hooks for vector parameter changes and index drops.

use std::sync::Arc;

use nodedb_vector::rerank::CodecSidecar;

use crate::engine::vector::checkpoint::PreparedGraphCheckpoint;
use crate::engine::vector::durable::StoredVectorConfig;
use crate::engine::vector::{HnswIndex, IndexIdMap, IndexSpans, VectorIndexKey, VectorState};
use crate::nodedb::LockExt;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::{CommitId, PublishHook};

/// Publishes a rebuilt graph checkpoint and clears the stale sidecar under the reader gate.
pub(super) struct SetRebuiltParamsHook<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    key: VectorIndexKey,
    prepared: Option<PreparedGraphCheckpoint>,
    index: Option<HnswIndex>,
    ids: Option<IndexIdMap>,
    spans: Option<IndexSpans>,
    replaced_index: Option<HnswIndex>,
    replaced_sidecar: Option<CodecSidecar>,
    ran: bool,
}

impl<S: StorageEngine> SetRebuiltParamsHook<S> {
    pub(super) fn new(
        state: Arc<VectorState<S>>,
        key: VectorIndexKey,
        prepared: PreparedGraphCheckpoint,
        index: HnswIndex,
        ids: IndexIdMap,
        spans: IndexSpans,
    ) -> Self {
        Self {
            state,
            key,
            prepared: Some(prepared),
            index: Some(index),
            ids: Some(ids),
            spans: Some(spans),
            replaced_index: None,
            replaced_sidecar: None,
            ran: false,
        }
    }
    pub(super) fn drop_replaced(self) {
        drop((self.replaced_index, self.replaced_sidecar));
    }
}

impl<S: StorageEngine> PublishHook for SetRebuiltParamsHook<S> {
    fn at_publish(&mut self, _commit: CommitId) {
        if let (Some(prepared), Some(index), Some(ids), Some(spans)) = (
            self.prepared.take(),
            self.index.take(),
            self.ids.take(),
            self.spans.take(),
        ) {
            {
                let mut indices = self.state.hnsw_indices.lock_or_recover();
                prepared.publish(&self.state, &self.key);
                self.state
                    .vector_id_map
                    .lock_or_recover()
                    .replace_index(&self.key, ids);
                self.state
                    .node_spans
                    .lock_or_recover()
                    .replace_index(&self.key, spans);
                self.replaced_index = indices.insert(self.key.clone(), index);
                self.state.evicted.lock_or_recover().remove(&self.key);
                self.replaced_sidecar = self
                    .state
                    .codec_sidecars
                    .lock_or_recover()
                    .remove(&self.key);
                self.state
                    .sidecar_revisions
                    .lock_or_recover()
                    .remove(&self.key);
            }
            if let Some(snapshots) = self.state.snapshots.get() {
                snapshots.bump_structural(self.key.collection());
            }
        }
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }
}

/// Publishes empty-index config changes and clears the stale sidecar under the reader gate.
pub(super) struct SetEmptyParamsHook<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    key: VectorIndexKey,
    config: Option<StoredVectorConfig>,
    replaced_sidecar: Option<CodecSidecar>,
    ran: bool,
}

impl<S: StorageEngine> SetEmptyParamsHook<S> {
    pub(super) fn new(
        state: Arc<VectorState<S>>,
        key: VectorIndexKey,
        config: StoredVectorConfig,
    ) -> Self {
        Self {
            state,
            key,
            config: Some(config),
            replaced_sidecar: None,
            ran: false,
        }
    }
    pub(super) fn drop_replaced(self) {
        drop(self.replaced_sidecar);
    }
}

impl<S: StorageEngine> PublishHook for SetEmptyParamsHook<S> {
    fn at_publish(&mut self, _commit: CommitId) {
        if let Some(config) = self.config.take() {
            config.publish(&self.state, &self.key);
        }
        self.replaced_sidecar = self
            .state
            .codec_sidecars
            .lock_or_recover()
            .remove(&self.key);
        self.state
            .sidecar_revisions
            .lock_or_recover()
            .remove(&self.key);
        if let Some(snapshots) = self.state.snapshots.get() {
            snapshots.bump_structural(self.key.collection());
        }
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }
}

/// Drops one vector index from in-memory state under the reader gate.
pub(super) struct DropIndexHook<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    key: VectorIndexKey,
    replaced_index: Option<HnswIndex>,
    replaced_sidecar: Option<CodecSidecar>,
    existed: bool,
    ran: bool,
}

impl<S: StorageEngine> DropIndexHook<S> {
    pub(super) fn new(state: Arc<VectorState<S>>, key: VectorIndexKey) -> Self {
        Self {
            state,
            key,
            replaced_index: None,
            replaced_sidecar: None,
            existed: false,
            ran: false,
        }
    }
    pub(super) fn into_existed(self) -> bool {
        drop((self.replaced_index, self.replaced_sidecar));
        self.existed
    }
}

impl<S: StorageEngine> PublishHook for DropIndexHook<S> {
    fn at_publish(&mut self, _commit: CommitId) {
        let existed = {
            let mut indices = self.state.hnsw_indices.lock_or_recover();
            self.replaced_index = indices.remove(&self.key);
            let was_resident = self.replaced_index.is_some();
            let was_evicted = self.state.evicted.lock_or_recover().remove(&self.key);
            self.state
                .cold_tombstones
                .lock_or_recover()
                .remove(&self.key);
            self.state.unloadable.lock_or_recover().remove(&self.key);
            self.state
                .vector_id_map
                .lock_or_recover()
                .remove_index(&self.key);
            self.state
                .node_spans
                .lock_or_recover()
                .forget_index(&self.key);
            let had_config = self
                .state
                .index_configs
                .lock_or_recover()
                .remove(&self.key)
                .is_some();
            self.state
                .graph_revisions
                .lock_or_recover()
                .remove(&self.key);
            self.state
                .per_index_config
                .lock_or_recover()
                .remove(&self.key);
            self.replaced_sidecar = self
                .state
                .codec_sidecars
                .lock_or_recover()
                .remove(&self.key);
            self.state
                .sidecar_revisions
                .lock_or_recover()
                .remove(&self.key);
            was_resident || was_evicted || had_config
        };
        if existed && let Some(snapshots) = self.state.snapshots.get() {
            snapshots.bump_structural(self.key.collection());
        }
        self.existed = existed;
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }
}
