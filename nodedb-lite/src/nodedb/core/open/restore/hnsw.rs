// SPDX-License-Identifier: Apache-2.0

//! Checked vector source metadata and immutable graph cache restoration.

use crate::engine::vector::durable::validate::{decode_saved, invalid_saved};
use crate::{
    engine::vector::{
        HnswIndex, VectorIdMap, VectorIndexKey, VectorSpans, durable::StoredVectorConfig,
        id_map::PersistedIdEntry, spans::PersistedSpans,
    },
    nodedb::core::types::{META_HNSW_COLLECTIONS, NodeDbLite, VECTOR_SPANS_KEY},
    storage::engine::StorageEngine,
};
use nodedb_types::{Namespace, error::NodeDbResult};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Config headers define reachability. Global cache inventories cannot revive detached indexes.
    pub(in crate::nodedb::core::open) async fn restore_hnsw_indices(
        storage: &Arc<S>,
    ) -> NodeDbResult<(
        HashMap<VectorIndexKey, HnswIndex>,
        VectorIdMap,
        VectorSpans,
        HashMap<VectorIndexKey, StoredVectorConfig>,
        HashMap<VectorIndexKey, crate::engine::vector::checkpoint::GraphStamp>,
        bool,
    )> {
        let configs =
            crate::engine::vector::durable::validate::read_configs(storage.as_ref()).await?;
        let has_global_meta = validate_global_metadata(storage.as_ref()).await?;
        let mut indices = HashMap::new();
        let mut ids = VectorIdMap::new();
        let mut spans = VectorSpans::default();
        let mut restored_configs = HashMap::with_capacity(configs.len());
        let mut flushed_stamps = HashMap::new();
        let mut any_rebuilt = false;
        for (key, config) in configs {
            match crate::engine::vector::load::restore_index(
                storage.as_ref(),
                &key,
                config.clone(),
                true,
            )
            .await?
            {
                Some(loaded) => {
                    ids.replace_index(&key, loaded.ids);
                    spans.replace_index(&key, loaded.spans);
                    if loaded.from_checkpoint {
                        flushed_stamps.insert(key.clone(), loaded.config.stamp());
                    } else {
                        any_rebuilt = true;
                    }
                    restored_configs.insert(key.clone(), loaded.config);
                    indices.insert(key, loaded.index);
                }
                None => {
                    restored_configs.insert(key, config);
                }
            }
        }
        let metadata_dirty = any_rebuilt || (!indices.is_empty() && !has_global_meta);
        Ok((
            indices,
            ids,
            spans,
            restored_configs,
            flushed_stamps,
            metadata_dirty,
        ))
    }
}

async fn validate_global_metadata<S: StorageEngine>(storage: &S) -> NodeDbResult<bool> {
    let mut present = true;
    if let Some(bytes) = storage.get(Namespace::Meta, META_HNSW_COLLECTIONS).await? {
        let keys: Vec<VectorIndexKey> = decode_saved(META_HNSW_COLLECTIONS, &bytes)?;
        let mut seen = HashSet::new();
        for key in keys {
            key.storage_name()?;
            if !seen.insert(key) {
                return Err(
                    invalid_saved(META_HNSW_COLLECTIONS, "duplicate cache index identity").into(),
                );
            }
        }
    } else {
        present = false;
    }
    if let Some(envelope) = storage.get(Namespace::Vector, b"hnsw_id_map").await? {
        let bytes = crate::storage::checksum::unwrap(&envelope)
            .ok_or_else(|| invalid_saved(b"hnsw_id_map", "ID-map checksum mismatch"))?;
        let entries: Vec<PersistedIdEntry> = decode_saved(b"hnsw_id_map", &bytes)?;
        let mut nodes = HashSet::new();
        let mut docs = HashSet::new();
        for (key, doc, node) in entries {
            key.storage_name()?;
            if !nodes.insert((key.clone(), node)) || !docs.insert((key, doc)) {
                return Err(
                    invalid_saved(b"hnsw_id_map", "duplicate/conflicting ID-map binding").into(),
                );
            }
        }
    } else {
        present = false;
    }
    if let Some(envelope) = storage.get(Namespace::Vector, VECTOR_SPANS_KEY).await? {
        let bytes = crate::storage::checksum::unwrap(&envelope)
            .ok_or_else(|| invalid_saved(VECTOR_SPANS_KEY, "span checksum mismatch"))?;
        let entries: PersistedSpans = decode_saved(VECTOR_SPANS_KEY, &bytes)?;
        let mut keys = HashSet::new();
        for (key, entries) in entries {
            key.storage_name()?;
            if !keys.insert(key) {
                return Err(
                    invalid_saved(VECTOR_SPANS_KEY, "duplicate span index identity").into(),
                );
            }
            let mut nodes = HashSet::new();
            for (node, _, from, to) in entries {
                if !nodes.insert(node) || to.is_some_and(|to| to < from) {
                    return Err(
                        invalid_saved(VECTOR_SPANS_KEY, "duplicate node or inverted span").into(),
                    );
                }
            }
        }
    } else {
        present = false;
    }
    Ok(present)
}
