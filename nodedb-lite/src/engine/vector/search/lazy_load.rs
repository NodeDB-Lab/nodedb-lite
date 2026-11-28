// SPDX-License-Identifier: Apache-2.0

//! Checked lazy loading uses authoritative config and immutable graph generations.

use crate::{
    engine::vector::{VectorIndexKey, VectorState},
    error::LiteError,
    nodedb::LockExt,
    storage::engine::StorageEngine,
};
use std::sync::Arc;

/// Make `key`'s index resident when storage holds one.
///
/// A resident graph serves every later read, so it loads from the latest commit, inside a snapshot scope or not.
pub(crate) async fn ensure_index_loaded<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
) -> Result<(), LiteError> {
    crate::storage::snapshot_scope::unscoped(load_resident(state, key)).await
}

async fn load_resident<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
) -> Result<(), LiteError> {
    loop {
        if state.hnsw_indices.lock_or_recover().contains_key(key) {
            crate::engine::vector::durable::check_source_authority(state, key).await?;
            let config = state.index_configs.lock_or_recover().get(key).cloned();
            let actual = state.graph_revisions.lock_or_recover().get(key).cloned();
            if config.is_some_and(|config| actual.as_ref() != Some(&config.stamp())) {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "vector index {key} resident graph trails its source config; reopen to rebuild checked source rows"
                    ),
                });
            }
            return Ok(());
        }
        let config = state.index_configs.lock_or_recover().get(key).cloned();
        let memory_stamp = config.as_ref().map(|config| config.stamp());
        let config = match config {
            Some(config) => Some(config),
            None => {
                crate::engine::vector::durable::load_config(state.storage.as_ref(), key).await?
            }
        };
        let Some(config) = config else {
            return Ok(());
        };
        if state.unloadable.lock_or_recover().contains(key) {
            return Err(LiteError::Corrupted {
                detail: format!(
                    "vector index {key} remains unloadable; restore checked source rows or reopen after repair"
                ),
            });
        }
        let loaded = match crate::engine::vector::load::restore_index(
            state.storage.as_ref(),
            key,
            config,
            true,
        )
        .await
        {
            Ok(loaded) => loaded,
            Err(error) => {
                let _indices = state.hnsw_indices.lock_or_recover();
                if state
                    .index_configs
                    .lock_or_recover()
                    .get(key)
                    .map(|current| current.stamp())
                    != memory_stamp
                {
                    continue;
                }
                if matches!(error, LiteError::Corrupted { .. }) {
                    state.unloadable.lock_or_recover().insert(key.clone());
                }
                return Err(error);
            }
        };
        let Some(loaded) = loaded else {
            return Ok(());
        };
        {
            let mut indices = state.hnsw_indices.lock_or_recover();
            if state
                .index_configs
                .lock_or_recover()
                .get(key)
                .map(|current| current.stamp())
                != memory_stamp
            {
                continue;
            }
            if indices.contains_key(key) {
                return Ok(());
            }
            state
                .vector_id_map
                .lock_or_recover()
                .replace_index(key, loaded.ids);
            state
                .node_spans
                .lock_or_recover()
                .replace_index(key, loaded.spans);
            state.codec_sidecars.lock_or_recover().remove(key);
            state.sidecar_revisions.lock_or_recover().remove(key);
            loaded.config.publish(state, key);
            indices.insert(key.clone(), loaded.index);
            crate::engine::vector::durable::mark_graph_current(state, key);
            state.unloadable.lock_or_recover().remove(key);
            state.evicted.lock_or_recover().remove(key);
        }
        if !crate::engine::vector::sidecar::try_restore_sidecar(state, key).await? {
            crate::engine::vector::sidecar::ensure_sidecar(state, key)?;
        }
        return Ok(());
    }
}

#[cfg(test)]
#[path = "lazy_load_tests.rs"]
mod tests;
