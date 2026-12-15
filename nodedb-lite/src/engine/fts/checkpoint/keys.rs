// SPDX-License-Identifier: Apache-2.0

//! Canonical checkpoint records and reversible native segment names.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::fts::key::FtsIndexKey;

const ROOT: &[u8] = b"\xFFfts";
pub(crate) const COLLECTIONS_KEY: &[u8] = b"\xFFfts\x00";
pub(crate) const SURROGATES_KEY: &[u8] = b"\xFFfts\x01";
pub(crate) const LAYOUT_KEY: &[u8] = b"\xFFfts\x02";
pub(crate) const SEGMENT_INDEX_PREFIX: &[u8] = b"fts:_seg_idx:";

#[derive(Debug)]
pub(super) enum StoredKey {
    Collections,
    Surrogates,
    Layout,
    DocLengths(FtsIndexKey),
    Meta(FtsIndexKey, &'static str),
    Posting(FtsIndexKey, String),
    Segment(FtsIndexKey),
}

fn component(out: &mut Vec<u8>, value: &str) -> NodeDbResult<()> {
    let length = u32::try_from(value.len())
        .map_err(|_| NodeDbError::storage("FTS identity exceeds the u32 component length limit"))?;
    out.extend_from_slice(&length.to_be_bytes());
    out.extend_from_slice(value.as_bytes());
    Ok(())
}

fn identity(out: &mut Vec<u8>, key: &FtsIndexKey) -> NodeDbResult<()> {
    component(out, key.collection())?;
    component(out, key.field())
}

fn record(tag: u8, key: &FtsIndexKey) -> NodeDbResult<Vec<u8>> {
    let mut out = ROOT.to_vec();
    out.push(tag);
    identity(&mut out, key)?;
    Ok(out)
}

pub(crate) fn doclens_key(key: &FtsIndexKey) -> NodeDbResult<Vec<u8>> {
    record(0x10, key)
}

pub(crate) fn meta_key(key: &FtsIndexKey, subkey: &str) -> NodeDbResult<Vec<u8>> {
    let tag = match subkey {
        "fieldnorms" => 0,
        "analyzer" => 1,
        "language" => 2,
        "fuzzy" => 3,
        _ => {
            return Err(NodeDbError::storage(format!(
                "unknown FTS metadata subkey {subkey:?}"
            )));
        }
    };
    let mut out = record(0x11, key)?;
    out.push(tag);
    Ok(out)
}

pub(crate) fn posting_prefix(key: &FtsIndexKey) -> NodeDbResult<Vec<u8>> {
    record(0x12, key)
}

pub(crate) fn posting_key(key: &FtsIndexKey, term: &str) -> NodeDbResult<Vec<u8>> {
    let mut out = record(0x12, key)?;
    component(&mut out, term)?;
    Ok(out)
}

pub(crate) fn segment_name(key: &FtsIndexKey) -> NodeDbResult<String> {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut bytes = ROOT.to_vec();
    identity(&mut bytes, key)?;
    let mut out = String::with_capacity(bytes.len().saturating_mul(2).saturating_add(1));
    out.push('k');
    for byte in bytes {
        out.push(HEX[usize::from(byte >> 4)] as char);
        out.push(HEX[usize::from(byte & 15)] as char);
    }
    Ok(out)
}

fn read_component<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let (length, rest) = input.split_at_checked(4)?;
    let length = u32::from_be_bytes(length.try_into().ok()?) as usize;
    let (value, rest) = rest.split_at_checked(length)?;
    let value = std::str::from_utf8(value).ok()?;
    *input = rest;
    Some(value)
}

fn read_identity(input: &mut &[u8]) -> Option<FtsIndexKey> {
    Some(FtsIndexKey::new(
        read_component(input)?,
        read_component(input)?,
    ))
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

pub(crate) fn decode_segment_name(name: &str) -> NodeDbResult<FtsIndexKey> {
    let decoded = name.strip_prefix('k').and_then(|hex| {
        if hex.len() % 2 != 0 {
            return None;
        }
        let bytes: Option<Vec<u8>> = hex
            .as_bytes()
            .as_chunks::<2>()
            .0
            .iter()
            .map(|pair| Some((nibble(pair[0])? << 4) | nibble(pair[1])?))
            .collect();
        let bytes = bytes?;
        let mut rest = bytes.strip_prefix(ROOT)?;
        let key = read_identity(&mut rest)?;
        rest.is_empty().then_some(key)
    });
    decoded.ok_or_else(|| invalid(name.as_bytes(), "invalid native segment identity"))
}

pub(super) fn decode_key(key: &[u8]) -> NodeDbResult<StoredKey> {
    if let Some(name) = key.strip_prefix(SEGMENT_INDEX_PREFIX) {
        let name = std::str::from_utf8(name)
            .map_err(|_| invalid(key, "native segment name is not UTF-8"))?;
        return decode_segment_name(name)
            .map(StoredKey::Segment)
            .map_err(|_| invalid(key, "invalid native segment identity"));
    }
    let decoded = key.strip_prefix(ROOT).and_then(|rest| {
        let (&tag, mut rest) = rest.split_first()?;
        if tag < 3 {
            return rest.is_empty().then_some(match tag {
                0 => StoredKey::Collections,
                1 => StoredKey::Surrogates,
                _ => StoredKey::Layout,
            });
        }
        let identity = read_identity(&mut rest)?;
        let value = match tag {
            0x10 => StoredKey::DocLengths(identity),
            0x11 => {
                let (&subkey, next) = rest.split_first()?;
                rest = next;
                let subkey = match subkey {
                    0 => "fieldnorms",
                    1 => "analyzer",
                    2 => "language",
                    3 => "fuzzy",
                    _ => return None,
                };
                StoredKey::Meta(identity, subkey)
            }
            0x12 => StoredKey::Posting(identity, read_component(&mut rest)?.to_owned()),
            _ => return None,
        };
        rest.is_empty().then_some(value)
    });
    decoded.ok_or_else(|| invalid(key, "invalid canonical record identity"))
}

pub(super) fn invalid(key: &[u8], detail: impl std::fmt::Display) -> NodeDbError {
    NodeDbError::storage(format!(
        "invalid FTS checkpoint key {key:02X?}: {detail}. Open with the matching earlier build to export and rebuild, or restore a valid backup"
    ))
}

#[cfg(test)]
#[path = "keys_tests.rs"]
mod tests;
