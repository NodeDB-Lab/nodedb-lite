// SPDX-License-Identifier: Apache-2.0

//! Canonical document identities followed by ordered signed system-time ordinals.

use crate::error::LiteError;
use nodedb_types::Namespace;

const ROOT: &[u8] = b"\xFFdoc";

/// Keep pointer values in their existing decimal representation.
pub fn format_sys_from(system_from: i64) -> String {
    format!("{system_from:020}")
}

fn component(out: &mut Vec<u8>, value: &str) {
    for &byte in value.as_bytes() {
        out.push(byte);
        if byte == 0 {
            out.push(0xFF);
        }
    }
    out.extend_from_slice(&[0, 1]);
}

pub fn coll_prefix(collection: &str) -> Vec<u8> {
    let mut key = ROOT.to_vec();
    component(&mut key, collection);
    key
}

pub fn doc_prefix(collection: &str, doc_id: &str) -> Vec<u8> {
    let mut key = coll_prefix(collection);
    component(&mut key, doc_id);
    key
}

fn prefix_end(mut prefix: Vec<u8>) -> Vec<u8> {
    if let Some(last) = prefix.last_mut() {
        *last = 2;
    }
    prefix
}

pub fn coll_prefix_end(collection: &str) -> Vec<u8> {
    prefix_end(coll_prefix(collection))
}

pub fn doc_prefix_end(collection: &str, doc_id: &str) -> Vec<u8> {
    prefix_end(doc_prefix(collection, doc_id))
}

pub fn latest_version_key(collection: &str, doc_id: &str) -> Vec<u8> {
    doc_prefix(collection, doc_id)
}

pub fn versioned_doc_key(
    collection: &str,
    doc_id: &str,
    system_from: i64,
) -> Result<Vec<u8>, LiteError> {
    let mut key = doc_prefix(collection, doc_id);
    key.extend_from_slice(&((system_from as u64) ^ (1 << 63)).to_be_bytes());
    Ok(key)
}

fn read_component(input: &mut &[u8]) -> Option<String> {
    let mut value = Vec::new();
    loop {
        let (&byte, rest) = input.split_first()?;
        *input = rest;
        if byte != 0 {
            value.push(byte);
            continue;
        }
        let (&escape, rest) = input.split_first()?;
        *input = rest;
        match escape {
            1 => return String::from_utf8(value).ok(),
            0xFF => value.push(0),
            _ => return None,
        }
    }
}

fn identity(key: &[u8]) -> Option<(String, String, &[u8])> {
    let mut rest = key.strip_prefix(ROOT)?;
    let collection = read_component(&mut rest)?;
    let id = read_component(&mut rest)?;
    Some((collection, id, rest))
}

pub fn decode_versioned_key(key: &[u8]) -> Result<(String, String, i64), LiteError> {
    let decoded = identity(key).and_then(|(collection, id, rest)| {
        let bytes: [u8; 8] = rest.try_into().ok()?;
        let ordinal = (u64::from_be_bytes(bytes) ^ (1 << 63)) as i64;
        Some((collection, id, ordinal))
    });
    decoded.ok_or_else(|| invalid_key(Namespace::DocumentHistory, key))
}

pub fn decode_latest_key(key: &[u8]) -> Result<(String, String), LiteError> {
    identity(key)
        .filter(|(_, _, rest)| rest.is_empty())
        .map(|(collection, id, _)| (collection, id))
        .ok_or_else(|| invalid_key(Namespace::LatestVersion, key))
}

pub fn parse_sys_from(key: &[u8]) -> Option<i64> {
    decode_versioned_key(key)
        .ok()
        .map(|(_, _, ordinal)| ordinal)
}

fn invalid_key(namespace: Namespace, key: &[u8]) -> LiteError {
    LiteError::Serialization {
        detail: format!(
            "invalid {namespace:?} key {key:02X?}. Open with the matching earlier build to export and rebuild, or restore a valid backup"
        ),
    }
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
