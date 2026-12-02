// SPDX-License-Identifier: Apache-2.0

use super::index_key;
use super::{CutScope, FtsCollectionManager, TextStamp, test_governor};
use nodedb_types::{Value, text_search::TextSearchParams};
use std::collections::{HashMap, HashSet};

fn fields(text: &str) -> HashMap<String, Value> {
    HashMap::from([("b".into(), Value::String(text.into()))])
}

fn hits(manager: &FtsCollectionManager, collection: &str, field: &str, text: &str) -> Vec<String> {
    manager
        .search(collection, field, text, 10, &TextSearchParams::default())
        .unwrap()
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect()
}

fn hits_at(
    manager: &FtsCollectionManager,
    collection: &str,
    field: &str,
    text: &str,
    at: i64,
) -> Vec<String> {
    let allowed = HashSet::from(["same".into()]);
    manager
        .search_at(
            collection,
            field,
            text,
            10,
            CutScope {
                allowed: Some(&allowed),
                at,
                params: &TextSearchParams::default(),
            },
        )
        .unwrap()
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect()
}

#[test]
fn field_and_neighboring_collection_keep_independent_writes_and_history() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .index_document_fields_at("a", "same", &fields("alpha"), TextStamp::kept(10))
        .unwrap();
    manager
        .index_document_fields_at("a:b", "same", &fields("omega"), TextStamp::kept(10))
        .unwrap();
    manager
        .index_document_fields_at("a", "same", &fields("beta"), TextStamp::kept(20))
        .unwrap();
    manager
        .index_document_fields_at("a:b", "same", &fields("sigma"), TextStamp::kept(20))
        .unwrap();
    assert_eq!(manager.collection_count(), 2);
    assert_eq!(
        manager.text_collections(),
        HashSet::from(["a".into(), "a:b".into()])
    );
    assert_eq!(hits(&manager, "a", "b", "beta"), ["same"]);
    assert_eq!(hits(&manager, "a:b", "", "sigma"), ["same"]);
    assert!(hits(&manager, "a", "b", "sigma").is_empty());
    assert!(hits(&manager, "a:b", "", "beta").is_empty());
    assert_eq!(hits_at(&manager, "a", "b", "alpha", 15), ["same"]);
    assert_eq!(hits_at(&manager, "a:b", "", "omega", 15), ["same"]);

    manager
        .remove_document_fields_at("a", "same", TextStamp::kept(30))
        .unwrap();
    assert!(hits(&manager, "a", "b", "beta").is_empty());
    assert_eq!(hits(&manager, "a:b", "", "sigma"), ["same"]);
    assert_eq!(
        manager
            .purge_versions_below(&|name| (name == "a").then_some(30), i64::MIN)
            .unwrap(),
        4
    );
    assert!(hits_at(&manager, "a", "b", "alpha", 15).is_empty());
    assert_eq!(hits_at(&manager, "a:b", "", "omega", 15), ["same"]);
}

#[test]
fn collection_replacement_and_drop_preserve_neighboring_indexes() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .index_document_fields("a", "old", &fields("alpha"))
        .unwrap();
    manager
        .index_document_fields("a:b", "neighbor", &fields("omega"))
        .unwrap();
    let record = manager.current_declaration_record("a");
    let mut replacement = manager.begin_replacement("a", record).unwrap();
    let surrogate = manager.reserve_surrogate("a", "new").unwrap();
    replacement
        .index_document_fields("new", surrogate, &fields("theta"))
        .unwrap();
    manager.publish_replacement(replacement).unwrap();
    assert!(hits(&manager, "a", "", "alpha").is_empty());
    assert_eq!(hits(&manager, "a", "b", "theta"), ["new"]);
    assert_eq!(hits(&manager, "a:b", "", "omega"), ["neighbor"]);
    manager.drop_collection("a").unwrap();
    assert!(!manager.has_text_index("a"));
    assert!(manager.has_text_index("a:b"));
    assert_eq!(manager.collection_count(), 1);
    assert_eq!(hits(&manager, "a:b", "b", "omega"), ["neighbor"]);
}

#[test]
fn unicode_nul_and_empty_components_keep_exact_ownership() {
    let mut manager = FtsCollectionManager::new(test_governor());
    let indexes = [
        ("", ""),
        ("", "b:c"),
        ("a\0", "b\0"),
        ("文😀", "field:😀"),
        ("a:b", ""),
    ];
    for (position, (collection, field)) in indexes.iter().enumerate() {
        manager
            .index_field(
                collection,
                field,
                &format!("row{position}"),
                &format!("token{position}"),
            )
            .unwrap();
    }
    assert_eq!(manager.collection_count(), 4);
    for (position, (collection, field)) in indexes.iter().enumerate() {
        assert_eq!(
            hits(&manager, collection, field, &format!("token{position}")),
            [format!("row{position}")]
        );
    }
    manager.drop_collection("").unwrap();
    assert!(!manager.has_text_index(""));
    assert_eq!(manager.collection_count(), 3);
    for (position, (collection, field)) in indexes.iter().enumerate().skip(2) {
        assert_eq!(
            hits(&manager, collection, field, &format!("token{position}")),
            [format!("row{position}")]
        );
    }
}

#[test]
fn field_analyzer_metadata_uses_its_actual_collection() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager.index_field("a", "b", "field", "running").unwrap();
    manager.index_document("a:b", "whole", "laufen").unwrap();
    manager.set_collection_analyzer("a", "english").unwrap();
    manager.set_collection_fuzzy("a", true).unwrap();
    manager.set_collection_analyzer("a:b", "german").unwrap();
    let field = &manager.indices[&index_key("a", "b")];
    let whole = &manager.indices[&index_key("a:b", "")];
    assert_eq!(
        field.get_collection_analyzer(0, 0, "a").unwrap().as_deref(),
        Some("english")
    );
    assert!(field.get_collection_fuzzy(0, 0, "a").unwrap());
    assert_eq!(field.get_collection_analyzer(0, 0, "a:b").unwrap(), None);
    assert_eq!(
        whole
            .get_collection_analyzer(0, 0, "a:b")
            .unwrap()
            .as_deref(),
        Some("german")
    );
    assert!(!whole.get_collection_fuzzy(0, 0, "a:b").unwrap());
}

#[test]
fn field_search_applies_only_its_collection_analyzer_and_fuzzy_default() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager.set_collection_analyzer("a", "english").unwrap();
    manager.set_collection_fuzzy("a", true).unwrap();
    manager.set_collection_analyzer("a:b", "hindi").unwrap();
    manager
        .index_field("a", "b", "field", "running database")
        .unwrap();
    manager
        .index_document("a:b", "whole", "running database")
        .unwrap();

    let field = &manager.indices[&index_key("a", "b")];
    let whole = &manager.indices[&index_key("a:b", "")];
    assert_eq!(
        field.analyze_for_collection(0, 0, "a", "running").unwrap(),
        ["run"]
    );
    assert_eq!(
        whole
            .analyze_for_collection(0, 0, "a:b", "running")
            .unwrap(),
        ["running"]
    );
    assert_eq!(hits(&manager, "a", "b", "runs"), ["field"]);
    assert!(hits(&manager, "a:b", "", "runs").is_empty());
    assert_eq!(hits(&manager, "a", "b", "database"), ["field"]);
    assert_eq!(hits(&manager, "a:b", "", "database"), ["whole"]);
    let fuzzy = manager
        .search("a", "b", "databse", 10, &TextSearchParams::default())
        .unwrap();
    assert_eq!(fuzzy.len(), 1);
    assert_eq!(fuzzy[0].doc_id, "field");
    assert!(fuzzy[0].fuzzy);
    assert!(hits(&manager, "a:b", "", "databse").is_empty());

    manager.set_collection_fuzzy("a", false).unwrap();
    manager.set_collection_fuzzy("a:b", true).unwrap();
    assert!(hits(&manager, "a", "b", "databse").is_empty());
    assert_eq!(hits(&manager, "a:b", "", "databse"), ["whole"]);
    assert_eq!(hits(&manager, "a", "b", "runs"), ["field"]);
}
