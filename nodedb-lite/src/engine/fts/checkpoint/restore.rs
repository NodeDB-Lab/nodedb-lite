// SPDX-License-Identifier: Apache-2.0

//! Read every checkpoint artifact before startup can modify storage.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use nodedb_mem::MemoryGovernor;
use nodedb_types::Namespace;
use nodedb_types::error::NodeDbResult;

#[cfg(not(target_arch = "wasm32"))]
use super::format::segment_name;
use super::format::{
    COLLECTIONS_KEY, FtsSurrogateState, LAYOUT_KEY, LAYOUT_PER_FIELD, SURROGATES_KEY, SerPosting,
    doclens_key,
};
use super::keys::{StoredKey, decode_key, invalid};
use super::{payload, restore_index};
use crate::engine::fts::{LiteFtsIndex, key::FtsIndexKey, manager::resident_index};
use crate::storage::engine::StorageEngine;

#[derive(Default)]
pub(crate) struct RestoredFts {
    pub indices: HashMap<FtsIndexKey, LiteFtsIndex>,
    pub id_to_surrogate: HashMap<String, u32>,
    pub surrogate_to_id: HashMap<u32, String>,
    pub next_surrogate: u32,
    pub per_field_layout: bool,
}

pub(crate) async fn restore_fts<S: StorageEngine>(
    storage: &S,
    governor: Arc<MemoryGovernor>,
) -> NodeDbResult<RestoredFts> {
    restore_fts_with_mode(storage, governor, true).await
}

/// Incomplete checkpoints can contain canonical orphan artifacts from interrupted flushes.
/// Check those artifacts without hydrating indexes or requiring completed catalog membership.
pub(crate) async fn restore_fts_with_mode<S: StorageEngine>(
    storage: &S,
    governor: Arc<MemoryGovernor>,
    load_postings: bool,
) -> NodeDbResult<RestoredFts> {
    let catalog_bytes = storage.get(Namespace::Fts, COLLECTIONS_KEY).await?;
    let layout = storage.get(Namespace::Fts, LAYOUT_KEY).await?;
    if layout
        .as_ref()
        .is_some_and(|bytes| bytes.as_slice() != [LAYOUT_PER_FIELD])
    {
        return Err(invalid(LAYOUT_KEY, "invalid checkpoint layout byte"));
    }
    let mut catalog = BTreeSet::new();
    if let Some(bytes) = &catalog_bytes {
        for (collection, field) in payload::decode::<Vec<(String, String)>>(COLLECTIONS_KEY, bytes)?
        {
            if !catalog.insert(FtsIndexKey::new(&collection, &field)) {
                return Err(invalid(COLLECTIONS_KEY, "duplicate index identity"));
            }
        }
    }
    let mut restored = RestoredFts {
        per_field_layout: layout.is_some(),
        next_surrogate: 1,
        ..RestoredFts::default()
    };
    let surrogate_bytes = storage.get(Namespace::Fts, SURROGATES_KEY).await?;
    if let Some(bytes) = &surrogate_bytes {
        let state: FtsSurrogateState = payload::decode(SURROGATES_KEY, bytes)?;
        if state.next_surrogate == 0
            || state.id_to_surrogate.len().checked_add(1) != Some(state.next_surrogate as usize)
        {
            return Err(invalid(
                SURROGATES_KEY,
                "surrogate counter does not follow its dense map",
            ));
        }
        for (id, surrogate) in state.id_to_surrogate {
            if surrogate == 0
                || surrogate >= state.next_surrogate
                || restored
                    .surrogate_to_id
                    .insert(surrogate, id.clone())
                    .is_some()
                || restored.id_to_surrogate.insert(id, surrogate).is_some()
            {
                return Err(invalid(
                    SURROGATES_KEY,
                    "duplicate or unassigned surrogate mapping",
                ));
            }
        }
        restored.next_surrogate = state.next_surrogate;
    }
    let complete_globals = catalog_bytes.is_some() && layout.is_some() && surrogate_bytes.is_some();
    if load_postings && catalog_bytes.is_some() && !complete_globals {
        return Err(invalid(
            COLLECTIONS_KEY,
            "checkpoint requires layout and surrogate records",
        ));
    }
    let mut required_postings: HashMap<FtsIndexKey, HashSet<u32>> = HashMap::new();
    if load_postings && complete_globals {
        for identity in &catalog {
            let index = resident_index(Arc::clone(&governor));
            let required = restore_index::load_metadata(
                storage,
                identity,
                &index,
                &restored.surrogate_to_id,
                restored.next_surrogate,
            )
            .await?;
            required_postings.insert(identity.clone(), required);
            restored.indices.insert(identity.clone(), index);
        }
    }
    let mut representations: HashMap<FtsIndexKey, bool> = HashMap::new();
    let mut start: Option<Vec<u8>> = None;
    let mut any = false;
    loop {
        let keys = storage
            .scan_keys_range(Namespace::Fts, start.as_deref(), None, 128)
            .await?;
        if keys.is_empty() {
            break;
        }
        any = true;
        for raw in &keys {
            let stored = decode_key(raw)?;
            match stored {
                StoredKey::Collections | StoredKey::Surrogates | StoredKey::Layout => {}
                StoredKey::DocLengths(identity) => {
                    if !restored.indices.contains_key(&identity) {
                        let bytes = required_value(storage, raw).await?;
                        restore_index::doc_lengths(raw, &bytes)?;
                    }
                }
                StoredKey::Meta(identity, subkey) => {
                    if !restored.indices.contains_key(&identity) {
                        let bytes = required_value(storage, raw).await?;
                        payload::metadata(raw, subkey, &bytes)?;
                    }
                }
                StoredKey::Posting(identity, term) => {
                    register_representation(
                        raw,
                        &identity,
                        false,
                        &restored.indices,
                        &mut representations,
                    )?;
                    let bytes = required_value(storage, raw).await?;
                    let values: Vec<SerPosting> = payload::decode(raw, &bytes)?;
                    restore_index::restore_postings(
                        raw,
                        &identity,
                        &term,
                        values,
                        restored.indices.get(&identity),
                        required_postings.get_mut(&identity),
                    )?;
                }
                StoredKey::Segment(identity) => {
                    if !required_value(storage, raw).await?.is_empty() {
                        return Err(invalid(
                            raw,
                            "native segment sentinel must contain an empty value",
                        ));
                    }
                    register_representation(
                        raw,
                        &identity,
                        true,
                        &restored.indices,
                        &mut representations,
                    )?;
                    restore_segment(
                        storage,
                        raw,
                        &identity,
                        restored.indices.get(&identity),
                        required_postings.get_mut(&identity),
                    )
                    .await?;
                }
            }
        }
        if let Some(mut last) = keys.into_iter().last() {
            last.push(0);
            start = Some(last);
        }
    }
    if load_postings && any && !complete_globals {
        return Err(invalid(
            COLLECTIONS_KEY,
            "trusted checkpoint has no complete catalog",
        ));
    }
    for (identity, required) in required_postings {
        if !required.is_empty() {
            return Err(invalid(
                &doclens_key(&identity)?,
                "document lengths refer to missing postings",
            ));
        }
    }
    Ok(restored)
}

async fn required_value<S: StorageEngine>(storage: &S, key: &[u8]) -> NodeDbResult<Vec<u8>> {
    storage
        .get(Namespace::Fts, key)
        .await?
        .ok_or_else(|| invalid(key, "record disappeared during restore"))
}

fn register_representation(
    raw: &[u8],
    identity: &FtsIndexKey,
    native: bool,
    indices: &HashMap<FtsIndexKey, LiteFtsIndex>,
    representations: &mut HashMap<FtsIndexKey, bool>,
) -> NodeDbResult<()> {
    if indices.contains_key(identity)
        && representations
            .insert(identity.clone(), native)
            .is_some_and(|prior| prior != native)
    {
        return Err(invalid(raw, "listed index mixes native and KV postings"));
    }
    Ok(())
}

async fn restore_segment<S: StorageEngine>(
    storage: &S,
    raw: &[u8],
    identity: &FtsIndexKey,
    index: Option<&LiteFtsIndex>,
    mut required: Option<&mut HashSet<u32>>,
) -> NodeDbResult<()> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        let segments = storage
            .as_fts_segment_ext()
            .ok_or_else(|| invalid(raw, "native segment reader is unavailable"))?;
        let name = segment_name(identity)?;
        let bytes = segments
            .open_fts_segment(&name)
            .await
            .map_err(|error| invalid(raw, error))?
            .ok_or_else(|| invalid(raw, "native segment sentinel refers to a missing segment"))?;
        payload::segment(raw, &bytes, |term, values| {
            restore_index::restore_postings(
                raw,
                identity,
                term,
                values,
                index,
                required.as_deref_mut(),
            )
        })
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = (storage, identity, index, &mut required);
        Err(invalid(raw, "native segment reader is unavailable"))
    }
}

#[cfg(test)]
#[path = "restore_tests.rs"]
mod tests;
