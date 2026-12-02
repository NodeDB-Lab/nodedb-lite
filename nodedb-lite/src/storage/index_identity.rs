// SPDX-License-Identifier: Apache-2.0

//! Exact persisted collection/field identities and reversible object names.

use nodedb_types::error::{NodeDbError, NodeDbResult};

pub(crate) fn encode(root: &[u8], collection: &str, field: &str) -> NodeDbResult<Vec<u8>> {
    let collection_len = component_length("collection", collection.len())?;
    let field_len = component_length("field", field.len())?;
    let length = root
        .len()
        .checked_add(8)
        .and_then(|length| length.checked_add(collection.len()))
        .and_then(|length| length.checked_add(field.len()))
        .ok_or_else(|| {
            NodeDbError::storage(format!(
                "Index identity lengths root={}, collection={}, field={} exceed addressable memory. Use shorter names",
                root.len(), collection.len(), field.len()
            ))
        })?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(length).map_err(|error| {
        NodeDbError::storage(format!(
            "Cannot allocate index identity of {length} bytes: {error}. Use shorter names"
        ))
    })?;
    bytes.extend_from_slice(root);
    bytes.extend_from_slice(&collection_len.to_be_bytes());
    bytes.extend_from_slice(collection.as_bytes());
    bytes.extend_from_slice(&field_len.to_be_bytes());
    bytes.extend_from_slice(field.as_bytes());
    Ok(bytes)
}

fn component_length(name: &str, length: usize) -> NodeDbResult<u32> {
    u32::try_from(length).map_err(|_| {
        NodeDbError::storage(format!(
            "Index identity {name} has {length} bytes, exceeding {}. Use a shorter {name} name",
            u32::MAX
        ))
    })
}

pub(crate) fn decode<'a>(root: &[u8], bytes: &'a [u8]) -> Option<(&'a str, &'a str)> {
    let mut rest = bytes.strip_prefix(root)?;
    let collection = read_component(&mut rest)?;
    let field = read_component(&mut rest)?;
    rest.is_empty().then_some((collection, field))
}

fn read_component<'a>(input: &mut &'a [u8]) -> Option<&'a str> {
    let (length, rest) = input.split_at_checked(4)?;
    let length = u32::from_be_bytes(length.try_into().ok()?) as usize;
    let (value, rest) = rest.split_at_checked(length)?;
    let value = std::str::from_utf8(value).ok()?;
    *input = rest;
    Some(value)
}

pub(crate) fn object_name(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut name = String::with_capacity(bytes.len().saturating_mul(2).saturating_add(1));
    name.push('k');
    for &byte in bytes {
        name.push(HEX[usize::from(byte >> 4)] as char);
        name.push(HEX[usize::from(byte & 15)] as char);
    }
    name
}

pub(crate) fn object_bytes(name: &str) -> Option<Vec<u8>> {
    let hex = name.strip_prefix('k')?.as_bytes();
    if !hex.len().is_multiple_of(2) {
        return None;
    }
    hex.as_chunks::<2>()
        .0
        .iter()
        .map(|pair| Some((nibble(pair[0])? << 4) | nibble(pair[1])?))
        .collect()
}

fn nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ROOT: &[u8] = b"\xFFindex";

    #[test]
    fn identity_roundtrips_exact_components() {
        for collection in ["", "a", "a:b", "a/b", "a\0b", "文😀"] {
            for field in ["", "b:c", "b/c", "\0", "文😀"] {
                let bytes = encode(ROOT, collection, field).unwrap();
                assert_eq!(decode(ROOT, &bytes), Some((collection, field)));
                let decoded = object_bytes(&object_name(&bytes)).unwrap();
                assert_eq!(decoded, bytes);
            }
        }
    }

    #[test]
    fn identities_do_not_alias_colon_slash_or_prefix_pairs() {
        let pairs = [
            ("a", "b:c"),
            ("a:b", "c"),
            ("a/b", "c"),
            ("a", "b/c"),
            ("a", "b"),
            ("ab", ""),
        ];
        let keys: std::collections::HashSet<_> = pairs
            .into_iter()
            .map(|(collection, field)| encode(ROOT, collection, field).unwrap())
            .collect();
        assert_eq!(keys.len(), pairs.len());
    }

    #[test]
    fn decoder_requires_complete_valid_utf8_identity() {
        let bytes = encode(ROOT, "c", "f").unwrap();
        for end in 0..bytes.len() {
            assert!(decode(ROOT, &bytes[..end]).is_none());
        }
        let mut trailing = bytes.clone();
        trailing.push(0);
        assert!(decode(ROOT, &trailing).is_none());
        assert!(decode(b"\xFFother", &bytes).is_none());
        let mut invalid_collection = bytes.clone();
        invalid_collection[ROOT.len() + 4] = 0xFF;
        assert!(decode(ROOT, &invalid_collection).is_none());
        let mut invalid_field = bytes;
        invalid_field[ROOT.len() + 9] = 0xFF;
        assert!(decode(ROOT, &invalid_field).is_none());
    }

    #[test]
    fn object_names_require_canonical_lowercase_hex() {
        assert_eq!(object_name(&[0, 0xAB, 0xFF]), "k00abff");
        assert_eq!(object_bytes("k00abff"), Some(vec![0, 0xAB, 0xFF]));
        assert_eq!(object_bytes("k"), Some(Vec::new()));
        for invalid in ["", "00abff", "K00abff", "k0", "k0A", "kzz", "ké"] {
            assert!(object_bytes(invalid).is_none(), "{invalid:?}");
        }
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn oversized_components_report_input_length_and_action() {
        let length = u32::MAX as usize + 1;
        let error = component_length("field", length).unwrap_err().to_string();
        assert!(error.contains("field"));
        assert!(error.contains(&length.to_string()));
        assert!(error.contains("Use a shorter field name"));
    }
}
