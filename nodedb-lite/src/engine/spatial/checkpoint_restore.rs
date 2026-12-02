// SPDX-License-Identifier: Apache-2.0

//! Read-only validation and catalog-selected spatial restoration.

use std::collections::{HashMap, HashSet};

use nodedb_mem::ScopedMemory;
use nodedb_spatial::rtree::RTree;
use nodedb_types::Namespace;
use nodedb_types::error::NodeDbResult;

use crate::engine::spatial::checkpoint_payload::{self as payload, TreeRecord};
use crate::engine::spatial::identity::{self, CATALOG_KEY, NEXT_ID_KEY, StoredKey};
use crate::engine::spatial::index::DocKey;
use crate::storage::engine::StorageEngine;

pub(crate) struct RestoredSpatial {
    pub(in crate::engine::spatial) indices: HashMap<(String, String), RTree>,
    pub(in crate::engine::spatial) doc_to_entry: HashMap<DocKey, u64>,
    pub(in crate::engine::spatial) next_id: u64,
    pub(crate) checkpoint_present: bool,
}

pub(crate) async fn restore_spatial<S: StorageEngine>(
    storage: &S,
    memory: &ScopedMemory,
) -> NodeDbResult<RestoredSpatial> {
    let catalog_bytes = storage.get(Namespace::Spatial, CATALOG_KEY).await?;
    let next_bytes = storage.get(Namespace::Spatial, NEXT_ID_KEY).await?;
    let mut catalog = HashSet::new();
    if let Some(bytes) = &catalog_bytes {
        for key in payload::decode::<Vec<(String, String)>>(CATALOG_KEY, bytes)? {
            if !catalog.insert(key) {
                return Err(identity::invalid(CATALOG_KEY, "duplicate index identity"));
            }
        }
    }
    let next_id = match &next_bytes {
        Some(bytes) => payload::decode(NEXT_ID_KEY, bytes)?,
        None => 1,
    };
    let mut indices = HashMap::new();
    let mut doc_to_entry = HashMap::new();
    let mut seen_docmaps = HashSet::new();
    let mut any = false;
    for (low, high) in identity::CHECKPOINT_RANGES {
        let mut start = low.to_vec();
        loop {
            let keys = storage
                .scan_keys_range(Namespace::Spatial, Some(&start), high, 128)
                .await?;
            let Some(last) = keys.last() else {
                break;
            };
            start = last.clone();
            start.push(0);
            any = true;
            for raw in &keys {
                match identity::decode_key(raw)? {
                    StoredKey::Catalog | StoredKey::NextId => {}
                    StoredKey::DocMap(collection, field) => {
                        let bytes = required_value(storage, raw).await?;
                        let pairs = payload::docmap(raw, &bytes)?;
                        let owner = (collection, field);
                        if catalog.contains(&owner) {
                            seen_docmaps.insert(owner.clone());
                            for (document, entry) in pairs {
                                doc_to_entry
                                    .insert((owner.0.clone(), owner.1.clone(), document), entry);
                            }
                        }
                    }
                    StoredKey::Tree(collection, field) => {
                        let bytes = required_value(storage, raw).await?;
                        let tree = match payload::tree_record(raw, &bytes)? {
                            TreeRecord::Inline(envelope) => {
                                payload::tree(raw, &envelope, memory.clone())?
                            }
                            TreeRecord::Native => {
                                native_tree(storage, raw, &collection, &field, memory).await?
                            }
                        };
                        let owner = (collection, field);
                        if catalog.contains(&owner) {
                            indices.insert(owner, tree);
                        } else {
                            payload::validate_tree(raw, &tree)?;
                        }
                    }
                }
            }
        }
    }
    if any && (catalog_bytes.is_none() || next_bytes.is_none()) {
        return Err(identity::invalid(
            CATALOG_KEY,
            "checkpoint requires catalog and next entry counter",
        ));
    }
    for owner in &catalog {
        let (collection, field) = owner;
        if !seen_docmaps.contains(owner) {
            return Err(identity::invalid(
                &identity::docmap_key(collection, field)?,
                "listed index has no document map",
            ));
        }
        if !indices.contains_key(owner) {
            return Err(identity::invalid(
                &identity::tree_key(collection, field)?,
                "listed index has no tree representation",
            ));
        }
    }
    validate_mappings(&indices, &doc_to_entry, next_id)?;
    Ok(RestoredSpatial {
        indices,
        doc_to_entry,
        next_id,
        checkpoint_present: catalog_bytes.is_some(),
    })
}

async fn required_value<S: StorageEngine>(storage: &S, key: &[u8]) -> NodeDbResult<Vec<u8>> {
    storage
        .get(Namespace::Spatial, key)
        .await?
        .ok_or_else(|| identity::invalid(key, "record disappeared during restore"))
}

async fn native_tree<S: StorageEngine>(
    storage: &S,
    key: &[u8],
    collection: &str,
    field: &str,
    memory: &ScopedMemory,
) -> NodeDbResult<RTree> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        let segments = storage
            .as_spatial_segment_ext()
            .ok_or_else(|| identity::invalid(key, "native segment store is unavailable"))?;
        let envelope = segments
            .open_spatial_segment(collection, field)
            .await?
            .ok_or_else(|| identity::invalid(key, "selected native segment is missing"))?;
        payload::tree(key, &envelope, memory.clone())
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = (storage, collection, field, memory);
        Err(identity::invalid(
            key,
            "native segment store is unavailable on this target",
        ))
    }
}

pub(in crate::engine::spatial) fn validate_mappings(
    indices: &HashMap<(String, String), RTree>,
    documents: &HashMap<DocKey, u64>,
    next_id: u64,
) -> NodeDbResult<()> {
    let mut all_ids = HashSet::new();
    let mut live_owners = HashMap::new();
    let mut max_id = 0;
    for ((collection, field), tree) in indices {
        let key = identity::tree_key(collection, field)?;
        for entry in tree.entries() {
            if entry.id == 0 || !all_ids.insert(entry.id) {
                return Err(identity::invalid(
                    &key,
                    "live entry ID is unassigned or duplicated",
                ));
            }
            max_id = max_id.max(entry.id);
            live_owners.insert(entry.id, (collection.as_str(), field.as_str()));
        }
        for ended in tree.history_rows().ended {
            if ended.sys_from >= ended.sys_to {
                return Err(identity::invalid(
                    &key,
                    format!(
                        "entry {} has invalid interval [{}, {})",
                        ended.entry_id, ended.sys_from, ended.sys_to
                    ),
                ));
            }
            if ended.entry_id == 0 || !all_ids.insert(ended.entry_id) {
                return Err(identity::invalid(
                    &key,
                    "ended entry ID is unassigned or duplicated",
                ));
            }
            max_id = max_id.max(ended.entry_id);
        }
    }
    if next_id == 0 || next_id <= max_id {
        return Err(identity::invalid(
            NEXT_ID_KEY,
            format!("next entry counter {next_id} does not exceed retained entry ID {max_id}"),
        ));
    }
    let mut bound = HashSet::with_capacity(documents.len());
    for ((collection, field, _), entry) in documents {
        if live_owners.get(entry) != Some(&(collection.as_str(), field.as_str()))
            || !bound.insert(*entry)
        {
            return Err(identity::invalid(
                &identity::docmap_key(collection, field)?,
                "document map does not name a unique live entry",
            ));
        }
    }
    if bound.len() != live_owners.len() {
        return Err(identity::invalid(
            CATALOG_KEY,
            "live tree entries have no document identity",
        ));
    }
    Ok(())
}
