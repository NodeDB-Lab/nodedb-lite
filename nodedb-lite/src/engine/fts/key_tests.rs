// SPDX-License-Identifier: Apache-2.0

use super::FtsIndexKey;
use nodedb_fts::IndexScope;

#[test]
fn exact_components_define_the_index_scope() {
    for collection in ["", "a", "a:b", "a\0b", "文😀"] {
        for field in ["", "_doc", "b:c", "b\0c", "文😀"] {
            let key = FtsIndexKey::new(collection, field);
            assert_eq!(key.collection(), collection);
            assert_eq!(key.field(), field);
            assert_eq!(key.scope(), IndexScope::from_key(collection, field));
        }
    }
    assert_ne!(FtsIndexKey::new("a", "b"), FtsIndexKey::new("a:b", ""));
    assert_ne!(FtsIndexKey::new("", "a:b"), FtsIndexKey::new("a", "b"));
}
