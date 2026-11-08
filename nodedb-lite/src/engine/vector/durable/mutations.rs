// SPDX-License-Identifier: Apache-2.0

//! Commit source deletions and their reconstructive config before graph changes.

use std::sync::Arc;

use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// Commit one source removal before applying its captured resident mutation.
pub(crate) async fn remove_with_config<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    document_id: &str,
) -> Result<Option<u32>, LiteError> {
    use crate::nodedb::LockExt;
    let (source, graph_stamp) = {
        let _indices = crate::engine::vector::resident::lock_resident(state, key).await?;
        let source = state.index_configs.lock_or_recover().get(key).cloned();
        let graph_stamp = state.graph_revisions.lock_or_recover().get(key).cloned();
        (source, graph_stamp)
    };
    let source_stamp = source.as_ref().map(super::StoredVectorConfig::stamp);
    let mut config = source;
    if let Some(config) = &mut config {
        config.advance()?;
    }
    let mut ops = vec![super::remove_op(key, document_id)?];
    if let Some(config) = &config {
        ops.push(config.put_op(key)?);
    }
    state.storage.batch_write(&ops).await?;
    let mut indices = state.hnsw_indices.lock_or_recover();
    let current = state
        .index_configs
        .lock_or_recover()
        .get(key)
        .map(super::StoredVectorConfig::stamp);
    let actual = state.graph_revisions.lock_or_recover().get(key).cloned();
    if current != source_stamp || actual != graph_stamp {
        return Err(LiteError::Corrupted {
            detail: format!(
                "vector index {key} changed during committed source deletion; reopen to rebuild checked source rows"
            ),
        });
    }
    let removed =
        crate::engine::vector::nodes::unbind_node(state, indices.get_mut(key), key, document_id);
    if let Some(config) = config {
        config.publish(state, key);
    }
    super::mark_graph_current(state, key);
    crate::engine::vector::sidecar::mark_sidecar_current(state, key);
    Ok(removed)
}
