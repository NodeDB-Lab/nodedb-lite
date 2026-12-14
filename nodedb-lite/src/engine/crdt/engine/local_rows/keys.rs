// SPDX-License-Identifier: BUSL-1.1

//! Storage key builders and parsers for local-only document rows and markers.

use crate::error::LiteError;

use super::super::types::{LOCAL_COLLECTION_KEY, LOCAL_LAMPORT_KEY, LOCAL_ROW_KEY};

/// Storage key of the marker of `collection`.
pub(crate) fn local_collection_key(collection: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(LOCAL_COLLECTION_KEY.len() + collection.len());
    key.extend_from_slice(LOCAL_COLLECTION_KEY);
    key.extend_from_slice(collection.as_bytes());
    key
}

/// Prefix shared by every collection marker.
pub(crate) fn local_collection_prefix() -> &'static [u8] {
    LOCAL_COLLECTION_KEY
}

/// The collection a marker key names. `None` for a key without the prefix
/// or with a name that is not UTF-8. An empty name is a valid collection.
pub(crate) fn collection_from_marker(key: &[u8]) -> Option<&str> {
    std::str::from_utf8(key.strip_prefix(LOCAL_COLLECTION_KEY)?).ok()
}

/// Storage key of the Lamport floor of `collection`.
pub(crate) fn local_lamport_key(collection: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(LOCAL_LAMPORT_KEY.len() + collection.len());
    key.extend_from_slice(LOCAL_LAMPORT_KEY);
    key.extend_from_slice(collection.as_bytes());
    key
}

/// Prefix shared by every Lamport floor.
pub(crate) fn local_lamport_prefix() -> &'static [u8] {
    LOCAL_LAMPORT_KEY
}

/// The collection a Lamport floor key names. `None` for a malformed key.
pub(crate) fn collection_from_lamport_key(key: &[u8]) -> Option<&str> {
    std::str::from_utf8(key.strip_prefix(LOCAL_LAMPORT_KEY)?).ok()
}

/// Storage key of row `doc_id` of `collection`.
pub(crate) fn local_row_key(collection: &str, doc_id: &str) -> Result<Vec<u8>, LiteError> {
    let mut key = local_row_prefix_for(collection)?;
    key.extend_from_slice(doc_id.as_bytes());
    Ok(key)
}

/// Prefix shared by every row of `collection`.
fn local_row_prefix_for(collection: &str) -> Result<Vec<u8>, LiteError> {
    let length = u32::try_from(collection.len()).map_err(|_| LiteError::BadRequest {
        detail: format!(
            "collection name of {} bytes exceeds the local-only row key limit. Use a shorter name",
            collection.len()
        ),
    })?;
    let mut key = Vec::with_capacity(LOCAL_ROW_KEY.len() + 4 + collection.len());
    key.extend_from_slice(LOCAL_ROW_KEY);
    key.extend_from_slice(&length.to_be_bytes());
    key.extend_from_slice(collection.as_bytes());
    Ok(key)
}

/// Prefix shared by every row of every collection.
pub(crate) fn local_row_prefix() -> &'static [u8] {
    LOCAL_ROW_KEY
}

/// The `(collection, doc_id)` a row key names. `None` for a malformed key.
pub(crate) fn row_from_key(key: &[u8]) -> Option<(&str, &str)> {
    let rest = key.strip_prefix(LOCAL_ROW_KEY)?;
    let (length, rest) = rest.split_first_chunk::<4>()?;
    let length = usize::try_from(u32::from_be_bytes(*length)).ok()?;
    if rest.len() < length {
        return None;
    }
    let (collection, doc_id) = rest.split_at(length);
    Some((
        std::str::from_utf8(collection).ok()?,
        std::str::from_utf8(doc_id).ok()?,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_keys_round_trip() {
        let key = local_row_key("my:coll", "doc:1").unwrap();
        assert_eq!(row_from_key(&key), Some(("my:coll", "doc:1")));
        assert!(key.starts_with(&local_row_prefix_for("my:coll").unwrap()));
        assert!(!key.starts_with(&local_row_prefix_for("my").unwrap()));
        let marker = local_collection_key("my:coll");
        assert_eq!(collection_from_marker(&marker), Some("my:coll"));
        assert_eq!(row_from_key(b"local_row:\x00"), None);
    }

    /// An empty collection name and an empty document id are valid names.
    #[test]
    fn empty_names_round_trip() {
        let key = local_row_key("", "doc6").unwrap();
        assert_eq!(row_from_key(&key), Some(("", "doc6")));
        let key = local_row_key("c", "").unwrap();
        assert_eq!(row_from_key(&key), Some(("c", "")));
        assert_eq!(collection_from_marker(&local_collection_key("")), Some(""));
        assert_eq!(
            collection_from_lamport_key(&local_lamport_key("")),
            Some("")
        );
    }
}
