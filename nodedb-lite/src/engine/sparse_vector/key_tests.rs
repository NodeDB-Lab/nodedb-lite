// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn canonical_keys_preserve_exact_identities() {
    for collection in ["", "a", "a:b", "a\0", "文😀"] {
        for field in ["", "b:c", "a", "a\0b", "文😀"] {
            let identity = SparseIndexKey::new(collection, field);
            let encoded = identity.documents_key().unwrap();
            match decode_key(&encoded).unwrap() {
                StoredKey::Index(decoded) => assert_eq!(decoded, identity),
                StoredKey::Marker => panic!("index key decoded as marker"),
            }
            assert!(encoded.starts_with(PREFIX));
            assert!(encoded.as_slice() < PREFIX_END);
        }
    }
    assert_ne!(
        SparseIndexKey::new("a", "b:c").documents_key().unwrap(),
        SparseIndexKey::new("a:b", "c").documents_key().unwrap()
    );
    assert_eq!(
        SparseIndexKey::new("c", ""),
        SparseIndexKey::new("c", "_sparse")
    );
}

#[test]
fn decoder_requires_exact_lengths_utf8_and_normalized_fields() {
    let canonical = SparseIndexKey::new("c", "f").documents_key().unwrap();
    for end in 0..canonical.len() {
        assert!(decode_key(&canonical[..end]).is_err());
    }
    let mut extra = canonical.clone();
    extra.push(0);
    assert!(decode_key(&extra).is_err());
    for invalid in [
        b"sparse:_indices".as_slice(),
        b"sparse:c:f:docs",
        b"sparse:\xFF\x02",
        b"sparse:\xFF\x01\x00\x00\x00\x01\xFF\x00\x00\x00\x01f",
        b"sparse:\xFF\x01\x00\x00\x00\x01c\x00\x00\x00\x00",
    ] {
        assert!(decode_key(invalid).is_err(), "{invalid:02X?}");
    }
    assert!(matches!(decode_key(MARKER_KEY).unwrap(), StoredKey::Marker));
}

#[test]
fn a_collection_prefix_selects_only_its_own_indexes() {
    let prefix = collection_documents_prefix("a").unwrap();
    for field in ["", "b", "b:c"] {
        let key = SparseIndexKey::new("a", field).documents_key().unwrap();
        assert!(key.starts_with(&prefix));
    }
    for (collection, field) in [("a:b", "c"), ("ab", "c"), ("", "a")] {
        let key = SparseIndexKey::new(collection, field)
            .documents_key()
            .unwrap();
        assert!(!key.starts_with(&prefix), "{collection:?}.{field:?}");
    }
}
