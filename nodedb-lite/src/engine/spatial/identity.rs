// SPDX-License-Identifier: Apache-2.0

//! Exact persisted ownership for spatial checkpoints and native objects.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::storage::index_identity;

pub(crate) const CATALOG_KEY: &[u8] = b"spatial:_collections";
pub(crate) const NEXT_ID_KEY: &[u8] = b"spatial:_next_id";
#[cfg(any(test, not(target_arch = "wasm32")))]
pub(crate) const SEGMENT_PREFIX: &str = "spatial/rtree/";
const ROOT: &[u8] = b"\xFFspa";
const DOCMAP_PREFIX: &[u8] = b"spatial:docmap:";
const TREE_PREFIX: &[u8] = b"spatial:rtree:";

/// The key ranges of the checkpoint records. The source rows sit between
/// them, so a checkpoint scan never reads them.
pub(super) const CHECKPOINT_RANGES: [(&[u8], Option<&[u8]>); 2] = [
    (b"", Some(super::source::SOURCE_PREFIX)),
    (super::source::SOURCE_END, None),
];

pub(super) enum StoredKey {
    Catalog,
    NextId,
    DocMap(String, String),
    Tree(String, String),
}

pub(crate) fn object_name(collection: &str, field: &str) -> NodeDbResult<String> {
    let bytes = index_identity::encode(ROOT, collection, field)?;
    Ok(index_identity::object_name(&bytes))
}

fn decode_name(name: &str) -> Option<(String, String)> {
    let bytes = index_identity::object_bytes(name)?;
    let (collection, field) = index_identity::decode(ROOT, &bytes)?;
    Some((collection.to_owned(), field.to_owned()))
}

fn record_key(prefix: &[u8], collection: &str, field: &str) -> NodeDbResult<Vec<u8>> {
    let mut key = prefix.to_vec();
    key.extend_from_slice(object_name(collection, field)?.as_bytes());
    Ok(key)
}

pub(crate) fn docmap_key(collection: &str, field: &str) -> NodeDbResult<Vec<u8>> {
    record_key(DOCMAP_PREFIX, collection, field)
}

pub(crate) fn tree_key(collection: &str, field: &str) -> NodeDbResult<Vec<u8>> {
    record_key(TREE_PREFIX, collection, field)
}

#[cfg(any(test, not(target_arch = "wasm32")))]
pub(crate) fn segment_name(collection: &str, field: &str) -> NodeDbResult<String> {
    Ok(format!(
        "{SEGMENT_PREFIX}{}",
        object_name(collection, field)?
    ))
}

#[cfg(test)]
fn decode_segment_name(name: &str) -> NodeDbResult<(String, String)> {
    name.strip_prefix(SEGMENT_PREFIX)
        .and_then(decode_name)
        .ok_or_else(|| invalid(name.as_bytes(), "invalid native segment identity"))
}

pub(super) fn decode_key(key: &[u8]) -> NodeDbResult<StoredKey> {
    if key == CATALOG_KEY {
        return Ok(StoredKey::Catalog);
    }
    if key == NEXT_ID_KEY {
        return Ok(StoredKey::NextId);
    }
    for (prefix, tree) in [(DOCMAP_PREFIX, false), (TREE_PREFIX, true)] {
        if let Some(name) = key.strip_prefix(prefix)
            && let Ok(name) = std::str::from_utf8(name)
            && let Some((collection, field)) = decode_name(name)
        {
            return Ok(if tree {
                StoredKey::Tree(collection, field)
            } else {
                StoredKey::DocMap(collection, field)
            });
        }
    }
    Err(invalid(key, "invalid canonical spatial identity"))
}

pub(super) fn invalid(key: &[u8], detail: impl std::fmt::Display) -> NodeDbError {
    NodeDbError::storage(format!(
        "invalid spatial checkpoint key {key:02X?}: {detail}. Open with the matching earlier build to export and rebuild, or restore a valid backup"
    ))
}

#[cfg(test)]
#[path = "identity_tests.rs"]
mod tests;
