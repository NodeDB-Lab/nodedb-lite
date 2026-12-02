// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn exact_components_roundtrip_across_record_and_segment_names() {
    for collection in ["", "a:b", "a/b", "a\0b", "文😀"] {
        for field in ["", "b:c", "b/c", "\0", "文😀"] {
            let name = segment_name(collection, field).unwrap();
            assert_eq!(
                decode_segment_name(&name).unwrap(),
                (collection.to_owned(), field.to_owned())
            );
            for key in [
                docmap_key(collection, field).unwrap(),
                tree_key(collection, field).unwrap(),
            ] {
                let (decoded_collection, decoded_field) = match decode_key(&key).unwrap() {
                    StoredKey::DocMap(c, f) | StoredKey::Tree(c, f) => (c, f),
                    _ => panic!("an owned record has an index identity"),
                };
                assert_eq!(
                    (decoded_collection.as_str(), decoded_field.as_str()),
                    (collection, field)
                );
            }
        }
    }
}

#[test]
fn colon_and_slash_pairs_have_distinct_storage_names() {
    for ((left_collection, left_field), (right_collection, right_field)) in
        [(("a", "b:c"), ("a:b", "c")), (("a/b", "c"), ("a", "b/c"))]
    {
        assert_ne!(
            docmap_key(left_collection, left_field).unwrap(),
            docmap_key(right_collection, right_field).unwrap()
        );
        assert_ne!(
            segment_name(left_collection, left_field).unwrap(),
            segment_name(right_collection, right_field).unwrap()
        );
    }
}

#[test]
fn old_and_malformed_names_are_rejected() {
    for key in [
        b"spatial:a:b:docmap".as_slice(),
        b"spatial:docmap:k00",
        b"spatial:rtree:kFF",
        b"spatial:_next_id\0",
    ] {
        assert!(decode_key(key).is_err());
    }
    for name in ["spatial/rtree/a/b", "spatial/rtree/k00", "k00"] {
        assert!(decode_segment_name(name).is_err());
    }
    let mut key = docmap_key("a", "b").unwrap();
    key.extend_from_slice(b"00");
    assert!(decode_key(&key).is_err());
}
