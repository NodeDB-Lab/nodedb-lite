// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn identities_roundtrip_without_aliases() {
    for collection in ["", "a", "a:b", "a\0", "文😀"] {
        for id in ["", "b:c", "a", "a\0", "a\0b", "文😀"] {
            let latest = latest_version_key(collection, id);
            assert_eq!(
                decode_latest_key(&latest).unwrap(),
                (collection.into(), id.into())
            );
            let key = versioned_doc_key(collection, id, -17).unwrap();
            assert_eq!(
                decode_versioned_key(&key).unwrap(),
                (collection.into(), id.into(), -17)
            );
            assert!(key >= doc_prefix(collection, id));
            assert!(key < doc_prefix_end(collection, id));
            assert!(key >= coll_prefix(collection));
            assert!(key < coll_prefix_end(collection));
        }
    }
    assert_ne!(
        latest_version_key("a", "b:c"),
        latest_version_key("a:b", "c")
    );
    assert_ne!(
        versioned_doc_key("a", "b:c", 1).unwrap(),
        versioned_doc_key("a:b", "c", 1).unwrap()
    );
}

#[test]
fn component_order_matches_utf8_identity_order() {
    let mut ids = ["文", "a\0b", "a", "", "a:b", "😀", "a\0", "ab"];
    ids.sort();
    let keys: Vec<_> = ids.iter().map(|id| latest_version_key("c", id)).collect();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    let collections: Vec<_> = ids
        .iter()
        .map(|collection| coll_prefix(collection))
        .collect();
    assert!(collections.windows(2).all(|pair| pair[0] < pair[1]));
    assert!(!latest_version_key("a:b", "c").starts_with(&coll_prefix("a")));
    assert!(
        !versioned_doc_key("a", "b:c", 1)
            .unwrap()
            .starts_with(&doc_prefix("a", "b"))
    );
}

#[test]
fn signed_ordinals_preserve_numeric_order() {
    let ordinals = [i64::MIN, -100, -1, 0, 1, 100, i64::MAX];
    let keys: Vec<_> = ordinals
        .iter()
        .map(|&ordinal| versioned_doc_key("", "\0", ordinal).unwrap())
        .collect();
    assert!(keys.windows(2).all(|pair| pair[0] < pair[1]));
    for (key, ordinal) in keys.iter().zip(ordinals) {
        assert_eq!(parse_sys_from(key), Some(ordinal));
    }
}

#[test]
fn decoders_require_complete_canonical_keys() {
    let good = versioned_doc_key("c", "d", 1).unwrap();
    for end in 0..good.len() {
        assert!(decode_versioned_key(&good[..end]).is_err());
    }
    let mut trailing = good.clone();
    trailing.push(0);
    assert!(decode_versioned_key(&trailing).is_err());
    assert!(decode_latest_key(&good).is_err());
    for malformed in [
        b"c:d\0 1".as_slice(),
        b"\xFFdocc\0\x02d\0\x01",
        b"\xFFdoc\xFF\0\x01d\0\x01",
        b"\xFFdocc\0\x01d\0",
    ] {
        assert!(decode_latest_key(malformed).is_err());
        assert!(decode_versioned_key(malformed).is_err());
    }
}
