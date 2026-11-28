// SPDX-License-Identifier: Apache-2.0

//! Exact sparse index ownership and canonical checkpoint keys.

use nodedb_types::error::{NodeDbError, NodeDbResult};

pub(super) const PREFIX: &[u8] = b"sparse:";
pub(super) const PREFIX_END: &[u8] = b"sparse;";
const ROOT: &[u8] = b"sparse:\xFF";
pub(super) const MARKER_KEY: &[u8] = b"sparse:\xFF\x00";

/// Exact collection and normalized field owning one sparse index.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct SparseIndexKey {
    collection: String,
    field: String,
}

impl SparseIndexKey {
    /// Address an index, mapping an omitted field to `_sparse`.
    pub fn new(collection: &str, field: &str) -> Self {
        Self {
            collection: collection.to_owned(),
            field: if field.is_empty() { "_sparse" } else { field }.to_owned(),
        }
    }

    /// Collection owning this index.
    pub fn collection(&self) -> &str {
        &self.collection
    }

    /// Normalized field owning this index.
    pub fn field(&self) -> &str {
        &self.field
    }

    pub(super) fn documents_key(&self) -> NodeDbResult<Vec<u8>> {
        let mut out = collection_documents_prefix(&self.collection)?;
        push_component(&mut out, &self.field)?;
        Ok(out)
    }
}

/// The prefix of the checkpoint blob key of every index of `collection`.
pub(super) fn collection_documents_prefix(collection: &str) -> NodeDbResult<Vec<u8>> {
    let mut out = ROOT.to_vec();
    out.push(1);
    push_component(&mut out, collection)?;
    Ok(out)
}

fn push_component(out: &mut Vec<u8>, part: &str) -> NodeDbResult<()> {
    let length = u32::try_from(part.len()).map_err(|_| {
        NodeDbError::storage("sparse index identity exceeds the u32 key length limit")
    })?;
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(part.as_bytes());
    Ok(())
}

pub(super) enum StoredKey {
    Marker,
    Index(SparseIndexKey),
}

pub(super) fn decode_key(key: &[u8]) -> NodeDbResult<StoredKey> {
    if key == MARKER_KEY {
        return Ok(StoredKey::Marker);
    }
    let decoded = key.strip_prefix(ROOT).and_then(|rest| {
        let mut rest = rest.strip_prefix(&[1])?;
        let collection = read_component(&mut rest)?;
        let field = read_component(&mut rest)?;
        if !rest.is_empty() || field.is_empty() {
            return None;
        }
        Some(SparseIndexKey { collection, field })
    });
    decoded
        .map(StoredKey::Index)
        .ok_or_else(|| invalid_checkpoint(key, "invalid sparse index identity"))
}

fn read_component(input: &mut &[u8]) -> Option<String> {
    let (length, rest) = input.split_at_checked(4)?;
    let length = u32::from_be_bytes(length.try_into().ok()?) as usize;
    let (value, rest) = rest.split_at_checked(length)?;
    let value = std::str::from_utf8(value).ok()?.to_owned();
    *input = rest;
    Some(value)
}

pub(super) fn invalid_checkpoint(key: &[u8], detail: impl std::fmt::Display) -> NodeDbError {
    NodeDbError::storage(format!(
        "invalid sparse checkpoint key {key:02X?}: {detail}. Open with the matching earlier build to export and rebuild, or restore a valid backup"
    ))
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
