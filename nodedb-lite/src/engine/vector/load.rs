// SPDX-License-Identifier: Apache-2.0

//! Restore one checked source index without modifying persisted records.

use crate::{
    engine::vector::{
        HnswIndex, IndexIdMap, IndexSpans, VectorIndexKey, durable::StoredVectorConfig,
    },
    error::LiteError,
    storage::engine::StorageEngine,
};
use nodedb_types::Namespace;

pub(crate) struct LoadedVectorIndex {
    pub index: HnswIndex,
    pub ids: IndexIdMap,
    pub spans: IndexSpans,
    pub config: StoredVectorConfig,
    pub from_checkpoint: bool,
}

pub(crate) async fn restore_index<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
    config: StoredVectorConfig,
    allow_primary_without_head: bool,
) -> Result<Option<LoadedVectorIndex>, LiteError> {
    restore_index_with_budget(storage, key, config, allow_primary_without_head, None).await
}

pub(crate) async fn restore_index_with_budget<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
    config: StoredVectorConfig,
    allow_primary_without_head: bool,
    budget: Option<usize>,
) -> Result<Option<LoadedVectorIndex>, LiteError> {
    if config.dim == 0 {
        return Ok(None);
    }
    let raw = key.checkpoint_key()?;
    let cached = match budget {
        Some(budget) => storage
            .scan_prefix_budgeted(Namespace::Vector, &raw, 1, budget)
            .await?
            .entries
            .into_iter()
            .find_map(|(key, value)| (key == raw).then_some(value)),
        None => storage.get(Namespace::Vector, &raw).await?,
    };
    if cached.is_none() && !allow_primary_without_head {
        return Ok(None);
    }
    let mut cache_error = None;
    let mut superseded = false;
    if let Some(envelope) = &cached {
        let graph = match crate::engine::vector::checkpoint::decode_checkpoint(&raw, envelope) {
            Ok(graph) => Some(graph),
            Err(error) => {
                cache_error = Some(error);
                None
            }
        };
        superseded = graph
            .as_ref()
            .is_some_and(|graph| checkpoint_superseded(&config, graph));
        if let Some(graph) = graph
            && graph.stamp == config.stamp()
        {
            match HnswIndex::from_checkpoint(&graph.bytes) {
                Ok(Some(index)) if checkpoint_matches(&config, &index) => {
                    #[cfg(not(target_arch = "wasm32"))]
                    let mut index = index;
                    let (ids, spans) = checked_metadata(&raw, &index, graph.bindings, graph.spans)?;
                    let inline = (0..index.len()).all(|node| {
                        u32::try_from(node)
                            .ok()
                            .and_then(|node| index.materialize_vector(node).ok())
                            .is_some_and(|vector| vector.len() == index.dim())
                    });
                    #[cfg(not(target_arch = "wasm32"))]
                    let mut ready = inline;
                    #[cfg(target_arch = "wasm32")]
                    let ready = inline;
                    #[cfg(not(target_arch = "wasm32"))]
                    if !ready && let Some(ext) = storage.as_vector_segment_ext() {
                        let name =
                            crate::engine::vector::checkpoint::backing_name(key, &graph.stamp)?;
                        match ext.open_vector_segment(&name).await {
                            Ok(Some(backing)) => {
                                match crate::engine::vector::segment::attach_verified(
                                    &mut index,
                                    backing,
                                    Some(&ids),
                                ) {
                                    Ok(()) => ready = true,
                                    Err(error) => cache_error = Some(error),
                                }
                            }
                            Ok(None) => {}
                            Err(error) => cache_error = Some(error),
                        }
                    }
                    if ready {
                        let from_checkpoint = index.dtype() == config.params.dtype;
                        let index = if !from_checkpoint {
                            crate::engine::vector::reconfigure::rebuild(
                                &index,
                                key,
                                config.dim,
                                config.params.clone(),
                            )?
                        } else {
                            index
                        };
                        return Ok(Some(LoadedVectorIndex {
                            index,
                            ids,
                            spans,
                            config,
                            from_checkpoint,
                        }));
                    }
                }
                Ok(_) => {}
                Err(error) => cache_error = Some(error.into()),
            }
        }
    }
    let mut rebuilt = match budget {
        Some(budget) => {
            crate::engine::vector::prepared_source::restore::rebuild_budgeted(
                storage, key, &config, budget,
            )
            .await?
        }
        None => {
            crate::engine::vector::durable::rebuild_index(
                storage,
                key,
                Some((config.dim, config.params.clone())),
            )
            .await?
        }
    };
    if rebuilt.is_none() {
        // A current checkpoint with live nodes and no source rows lost its rows.
        // A superseded checkpoint without rows belongs to an index the committed config emptied.
        if cached.is_some() && !superseded {
            return Err(cache_error.unwrap_or_else(|| {
                crate::engine::vector::durable::validate::invalid_saved(
                    &raw,
                    "cached graph cannot be recovered without its primary rows",
                )
            }));
        }
        rebuilt = Some((
            HnswIndex::new(config.dim, config.params.clone()),
            IndexIdMap::default(),
        ));
    }
    let Some((index, ids)) = rebuilt else {
        return Ok(None);
    };
    let mut config = config;
    config.graph_generation = nodedb_types::id_gen::uuid_v7();
    Ok(Some(LoadedVectorIndex {
        index,
        ids,
        spans: IndexSpans::default(),
        config,
        from_checkpoint: false,
    }))
}

/// The committed config replaces what `graph` holds, so the source rows alone define the index.
///
/// A later revision or another incarnation committed after the checkpoint.
/// A checkpoint without bindings holds no vector the rows could be missing.
fn checkpoint_superseded(
    config: &StoredVectorConfig,
    graph: &crate::engine::vector::checkpoint::StoredGraphCheckpoint,
) -> bool {
    graph.bindings.is_empty()
        || graph.stamp.incarnation != config.incarnation
        || graph.stamp.revision < config.revision
}

fn checkpoint_matches(config: &StoredVectorConfig, index: &HnswIndex) -> bool {
    // Checkpoints materialize every dtype as f32 while retaining exact node identities.
    let mut checkpoint_config = config.clone();
    checkpoint_config.params.dtype = index.dtype();
    checkpoint_config.matches_index(index)
}

fn checked_metadata(
    raw: &[u8],
    index: &HnswIndex,
    bindings: Vec<(String, u32)>,
    spans: Vec<crate::engine::vector::spans::PersistedSpan>,
) -> Result<(IndexIdMap, IndexSpans), LiteError> {
    let count = index.len();
    let mut docs = std::collections::HashSet::new();
    let mut nodes = std::collections::HashSet::new();
    let mut ids = IndexIdMap::default();
    for (doc, node) in bindings {
        if node as usize >= count || !docs.insert(doc.clone()) || !nodes.insert(node) {
            return Err(crate::engine::vector::durable::validate::invalid_saved(
                raw,
                "duplicate or out-of-range graph binding",
            ));
        }
        ids.bind(&doc, node);
    }
    for node in 0..count {
        let node = u32::try_from(node).map_err(|_| {
            crate::engine::vector::durable::validate::invalid_saved(
                raw,
                "graph node exceeds u32 identity",
            )
        })?;
        if !index.is_deleted(node) && !nodes.contains(&node) {
            return Err(crate::engine::vector::durable::validate::invalid_saved(
                raw,
                "live graph node has no document binding",
            ));
        }
    }
    let mut seen = std::collections::HashSet::new();
    for (node, _, from, to) in &spans {
        if *node as usize >= count || !seen.insert(*node) || to.is_some_and(|to| to < *from) {
            return Err(crate::engine::vector::durable::validate::invalid_saved(
                raw,
                "duplicate, out-of-range, or inverted graph span",
            ));
        }
    }
    Ok((ids, IndexSpans::from_entries(spans)))
}
