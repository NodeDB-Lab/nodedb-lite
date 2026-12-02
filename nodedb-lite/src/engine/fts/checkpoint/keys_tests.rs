// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn structured_names_roundtrip_without_aliases() {
    for collection in ["", "a", "a:b", "a\0b", "文😀"] {
        for field in ["", "b", "b:c", "_doc", "\0文"] {
            let identity = FtsIndexKey::new(collection, field);
            let name = segment_name(&identity).unwrap();
            assert_eq!(decode_segment_name(&name).unwrap(), identity);
            assert!(
                name.bytes()
                    .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit())
            );
            let key = doclens_key(&identity).unwrap();
            assert!(
                matches!(decode_key(&key), Ok(StoredKey::DocLengths(decoded)) if decoded == identity)
            );
            for subkey in ["fieldnorms", "analyzer", "language", "fuzzy"] {
                let key = meta_key(&identity, subkey).unwrap();
                assert!(
                    matches!(decode_key(&key), Ok(StoredKey::Meta(decoded, label)) if decoded == identity && label == subkey)
                );
            }
            let key = posting_key(&identity, "a\0:文").unwrap();
            assert!(
                matches!(decode_key(&key), Ok(StoredKey::Posting(decoded, term)) if decoded == identity && term == "a\0:文")
            );
        }
    }
    let field = FtsIndexKey::new("a", "b");
    let whole = FtsIndexKey::new("a:b", "");
    assert_ne!(doclens_key(&field).unwrap(), doclens_key(&whole).unwrap());
    assert_ne!(segment_name(&field).unwrap(), segment_name(&whole).unwrap());
}

#[test]
fn exact_decoders_reject_truncation_and_trailing_data() {
    let identity = FtsIndexKey::new("a\0b", "文");
    let key = posting_key(&identity, "term").unwrap();
    for end in 0..key.len() {
        assert!(decode_key(&key[..end]).is_err());
    }
    let mut extra = key;
    extra.push(0);
    assert!(decode_key(&extra).is_err());
    for key in [
        b"fts:_collections".as_slice(),
        b"fts:a:b:doclens",
        b"fts:_seg_idx:a:b",
        b"\xFFfts\x03",
    ] {
        assert!(decode_key(key).is_err());
    }
    let name = segment_name(&identity).unwrap();
    for name in [
        &name[..name.len() - 1],
        &format!("{name}00"),
        &name.to_uppercase(),
    ] {
        assert!(decode_segment_name(name).is_err());
    }
}
