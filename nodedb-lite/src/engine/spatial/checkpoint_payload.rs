// SPDX-License-Identifier: Apache-2.0

//! Checked spatial checkpoint payloads.

use std::collections::HashSet;

use nodedb_mem::ScopedMemory;
use nodedb_spatial::rtree::RTree;
use nodedb_types::error::NodeDbResult;
use zerompk::{FromMessagePack, Read, SliceReader};

use super::identity::invalid;

pub(super) enum TreeRecord {
    Native,
    Inline(Vec<u8>),
}

pub(super) fn tree_record(key: &[u8], bytes: &[u8]) -> NodeDbResult<TreeRecord> {
    let (kind, envelope): (u8, Vec<u8>) = decode(key, bytes)?;
    match kind {
        0 if envelope.is_empty() => Ok(TreeRecord::Native),
        1 => Ok(TreeRecord::Inline(envelope)),
        _ => Err(invalid(
            key,
            "invalid tree representation or native payload",
        )),
    }
}

pub(super) fn decode<'de, T: FromMessagePack<'de>>(
    key: &[u8],
    bytes: &'de [u8],
) -> NodeDbResult<T> {
    let mut reader = SliceReader::new(bytes);
    let value = T::read(&mut reader).map_err(|error| invalid(key, error))?;
    if !matches!(reader.peek_marker(), Err(zerompk::Error::BufferTooSmall)) {
        return Err(invalid(key, "payload contains trailing bytes"));
    }
    Ok(value)
}

pub(super) fn docmap(key: &[u8], bytes: &[u8]) -> NodeDbResult<Vec<(String, u64)>> {
    let pairs: Vec<(String, u64)> = decode(key, bytes)?;
    let mut documents = HashSet::with_capacity(pairs.len());
    let mut entries = HashSet::with_capacity(pairs.len());
    for (document, entry) in &pairs {
        if *entry == 0 || !documents.insert(document.as_str()) || !entries.insert(*entry) {
            return Err(invalid(
                key,
                "duplicate document or unassigned spatial entry ID",
            ));
        }
    }
    Ok(pairs)
}

pub(super) fn tree(key: &[u8], envelope: &[u8], memory: ScopedMemory) -> NodeDbResult<RTree> {
    let bytes = crate::storage::checksum::unwrap(envelope)
        .ok_or_else(|| invalid(key, "R-tree CRC32C envelope does not match"))?;
    let tree = RTree::from_checkpoint(&bytes, None, memory).map_err(|error| invalid(key, error))?;
    Ok(tree)
}

pub(super) fn validate_tree(key: &[u8], tree: &RTree) -> NodeDbResult<()> {
    let mut ids = HashSet::new();
    for entry in tree.entries() {
        if entry.id == 0 || !ids.insert(entry.id) {
            return Err(invalid(
                key,
                "duplicate or unassigned live spatial entry ID",
            ));
        }
    }
    for ended in tree.history_rows().ended {
        if ended.entry_id == 0 || !ids.insert(ended.entry_id) || ended.sys_from >= ended.sys_to {
            return Err(invalid(
                key,
                "invalid ended spatial entry identity or interval",
            ));
        }
    }
    Ok(())
}
