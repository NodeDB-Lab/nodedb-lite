// SPDX-License-Identifier: Apache-2.0

//! Build changed graph parameters privately while retaining node identities.

use crate::nodedb::LockExt;
use crate::{
    engine::vector::{HnswIndex, HnswParams, VectorIndexKey, VectorState},
    error::LiteError,
    storage::engine::StorageEngine,
};
use std::sync::Arc;

pub(crate) struct PreparedReconfiguredIndex {
    pub index: Option<HnswIndex>,
    pub ids: crate::engine::vector::IndexIdMap,
    pub spans: crate::engine::vector::IndexSpans,
    pub source_config: Option<crate::engine::vector::durable::StoredVectorConfig>,
}

pub(crate) async fn prepare_reconfigured_index<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    dim: usize,
    params: HnswParams,
) -> Result<PreparedReconfiguredIndex, LiteError> {
    prepare_index(state, key, dim, params).await
}

async fn prepare_index<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    dim: usize,
    params: HnswParams,
) -> Result<PreparedReconfiguredIndex, LiteError> {
    if params.m == 0 || params.m0 == 0 || params.ef_construction == 0 {
        return Err(LiteError::BadRequest {
            detail: "vector parameters require positive m, m0 and ef_construction".into(),
        });
    }
    crate::engine::vector::durable::check_source_authority(state, key).await?;
    {
        let indices = state.hnsw_indices.lock_or_recover();
        if let Some(existing) = indices.get(key) {
            let config = state.index_configs.lock_or_recover().get(key).cloned();
            let actual = state.graph_revisions.lock_or_recover().get(key).cloned();
            if config
                .as_ref()
                .is_none_or(|config| actual.as_ref() != Some(&config.stamp()))
            {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "vector graph {key} trails its source config; reopen to rebuild checked source rows"
                    ),
                });
            }
            let ids = state
                .vector_id_map
                .lock_or_recover()
                .index(key)
                .cloned()
                .unwrap_or_default();
            let spans = state
                .node_spans
                .lock_or_recover()
                .index(key)
                .cloned()
                .unwrap_or_default();
            return Ok(PreparedReconfiguredIndex {
                index: Some(rebuild(existing, key, dim, params)?),
                ids,
                spans,
                source_config: config,
            });
        }
    }
    let config = state.index_configs.lock_or_recover().get(key).cloned();
    if let Some(config) = config.clone()
        && let Some(loaded) =
            crate::engine::vector::load::restore_index(state.storage.as_ref(), key, config, true)
                .await?
    {
        return Ok(PreparedReconfiguredIndex {
            index: Some(rebuild(&loaded.index, key, dim, params)?),
            ids: loaded.ids,
            spans: loaded.spans,
            source_config: Some(loaded.config),
        });
    }
    Ok(PreparedReconfiguredIndex {
        index: (dim != 0).then(|| HnswIndex::new(dim, params)),
        ids: Default::default(),
        spans: Default::default(),
        source_config: config,
    })
}

#[cfg(test)]
thread_local! {
    /// Full graph rebuilds on this thread, so tests can prove a write path runs none.
    pub(crate) static REBUILDS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Re-insert every node of `existing` into a new graph built with `params`.
///
/// This costs a full graph build. Only a parameter change or a dtype conversion at load needs it.
pub(super) fn rebuild(
    existing: &HnswIndex,
    key: &VectorIndexKey,
    dim: usize,
    params: HnswParams,
) -> Result<HnswIndex, LiteError> {
    #[cfg(test)]
    REBUILDS.with(|count| count.set(count.get() + 1));
    if dim != 0 {
        nodedb_vector::error::check_dim(existing.dim(), dim)?;
    }
    let mut replacement = HnswIndex::new(existing.dim(), params);
    let count = u32::try_from(existing.len()).map_err(|_| LiteError::Corrupted {
        detail: format!("vector index {key} exceeds node IDs; export and rebuild"),
    })?;
    for node in 0..count {
        replacement.insert(existing.materialize_vector(node)?)?;
    }
    for node in 0..count {
        if existing.is_deleted(node) {
            replacement.delete(node);
        }
    }
    Ok(replacement)
}
