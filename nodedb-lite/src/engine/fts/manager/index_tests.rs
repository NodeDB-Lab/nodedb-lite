// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Surrogate;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use super::super::registry::test_governor;
use super::{FtsCollectionManager, TextStamp};
use crate::engine::fts::manager::index_key;

fn doc(pairs: &[(&str, &str)]) -> HashMap<String, Value> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), Value::String((*v).to_owned())))
        .collect()
}

fn hits(mgr: &FtsCollectionManager, field: &str, query: &str) -> Vec<String> {
    mgr.search("col", field, query, 10, &TextSearchParams::default())
        .expect("search must succeed")
        .into_iter()
        .map(|r| r.doc_id)
        .collect()
}

#[test]
fn clearing_a_document_removes_it_from_the_index() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document("col", "doc1", "the quick brown fox")
        .expect("index update must succeed");
    assert_eq!(hits(&mgr, "", "quick"), vec!["doc1"]);

    // An update that strips every indexable word is a removal, not a no-op:
    // the document must stop matching the words it used to contain.
    mgr.index_document("col", "doc1", "")
        .expect("index update must succeed");
    assert!(
        hits(&mgr, "", "quick").is_empty(),
        "cleared document must not keep matching its prior terms"
    );
}

#[test]
fn clearing_a_field_removes_it_from_the_field_index() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_field("col", "title", "doc1", "the quick brown fox")
        .expect("index update must succeed");
    assert!(
        !mgr.indices
            .get(&index_key("col", "title"))
            .expect("field index exists")
            .memtable()
            .is_empty(),
        "field index must hold the document's postings"
    );

    mgr.index_field("col", "title", "doc1", "")
        .expect("index update must succeed");
    assert!(
        mgr.indices
            .get(&index_key("col", "title"))
            .expect("field index exists")
            .memtable()
            .is_empty(),
        "cleared field must not keep its prior postings"
    );
}

#[test]
fn schemaless_document_is_indexed_per_field_and_whole() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document_fields("col", "d1", &doc(&[("title", "rust"), ("body", "python")]))
        .expect("index update must succeed");

    assert_eq!(hits(&mgr, "title", "rust"), vec!["d1"]);
    assert!(hits(&mgr, "title", "python").is_empty());
    assert_eq!(hits(&mgr, "body", "python"), vec!["d1"]);
    assert_eq!(hits(&mgr, "", "python"), vec!["d1"]);
}

#[test]
fn rewriting_without_a_field_retracts_it_from_that_field_index() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document_fields("col", "d1", &doc(&[("title", "rust"), ("body", "python")]))
        .expect("index update must succeed");
    mgr.index_document_fields("col", "d1", &doc(&[("title", "rust")]))
        .expect("index update must succeed");

    assert!(hits(&mgr, "body", "python").is_empty());
    assert!(hits(&mgr, "", "python").is_empty());
    assert_eq!(hits(&mgr, "title", "rust"), vec!["d1"]);
}

#[test]
fn removing_a_document_clears_every_index_of_the_collection() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document_fields("col", "d1", &doc(&[("title", "rust"), ("body", "python")]))
        .expect("index update must succeed");
    mgr.remove_document_fields("col", "d1")
        .expect("removal must succeed");

    assert!(hits(&mgr, "title", "rust").is_empty());
    assert!(hits(&mgr, "body", "python").is_empty());
    assert!(hits(&mgr, "", "rust").is_empty());
}

#[test]
fn a_field_named_doc_is_its_own_index() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document_fields("col", "d1", &doc(&[("_doc", "alpha"), ("title", "beta")]))
        .expect("index update must succeed");

    assert_eq!(hits(&mgr, "_doc", "alpha"), vec!["d1"]);
    assert!(
        hits(&mgr, "_doc", "beta").is_empty(),
        "`_doc` holds only its own field"
    );
    assert_eq!(
        hits(&mgr, "", "beta"),
        vec!["d1"],
        "the whole document holds both"
    );
}

#[test]
fn fts_delete_doc_removes_only_targeted_doc() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document("col", "doc1", "rust programming language")
        .expect("index update must succeed");
    mgr.index_document("col", "doc2", "rust is fast and safe")
        .expect("index update must succeed");
    mgr.index_document("col", "doc3", "python is also great")
        .expect("index update must succeed");

    // Register origin surrogate for doc2 (as if FtsIndexDoc was dispatched).
    mgr.register_origin_surrogate(Surrogate(42), "doc2");

    let removed = mgr
        .remove_by_origin_surrogate("col", Surrogate(42), TextStamp::UNVERSIONED)
        .expect("removal must succeed");
    assert!(removed.is_some(), "doc2 must be found and removed");

    let ids = hits(&mgr, "", "rust");
    assert!(
        ids.contains(&"doc1".to_owned()),
        "doc1 must still be present"
    );
    assert!(!ids.contains(&"doc2".to_owned()), "doc2 must be removed");
}

#[test]
fn fts_delete_doc_unknown_surrogate_returns_none() {
    let mut mgr = FtsCollectionManager::new(test_governor());
    mgr.index_document("col", "doc1", "hello world")
        .expect("index update must succeed");

    let removed = mgr
        .remove_by_origin_surrogate("col", Surrogate(99), TextStamp::UNVERSIONED)
        .expect("removal must succeed");
    assert!(removed.is_none(), "unknown surrogate must return None");
    assert_eq!(hits(&mgr, "", "hello"), vec!["doc1"]);
}

fn fts_allocated(governor: &nodedb_mem::MemoryGovernor) -> usize {
    governor
        .snapshot()
        .into_iter()
        .find(|entry| entry.engine == nodedb_mem::EngineId::Fts)
        .expect("fts engine is tracked")
        .allocated
}

fn populated(stamp: TextStamp) -> (FtsCollectionManager, Arc<nodedb_mem::MemoryGovernor>) {
    let governor = test_governor();
    let mut mgr = FtsCollectionManager::new(Arc::clone(&governor));
    for n in 0..200 {
        let fields = doc(&[
            ("title", &format!("alpha item{n}")),
            ("body", &format!("beta gamma word{} word{n}", n % 7)),
        ]);
        mgr.index_document_fields_at("col", &format!("d{n}"), &fields, stamp)
            .expect("index must succeed");
    }
    (mgr, governor)
}

#[test]
fn ending_a_collection_matches_removing_each_document() {
    for (write, end) in [
        (TextStamp::kept(1), TextStamp::kept(2)),
        (TextStamp::transient(1), TextStamp::transient(2)),
        (TextStamp::UNVERSIONED, TextStamp::UNVERSIONED),
    ] {
        let (mut bulk, bulk_gov) = populated(write);
        let (mut each, each_gov) = populated(write);
        bulk.end_collection_text("col", end)
            .expect("end must succeed");
        for n in 0..200 {
            each.remove_document_fields_at("col", &format!("d{n}"), end)
                .expect("removal must succeed");
        }
        assert_eq!(fts_allocated(&bulk_gov), fts_allocated(&each_gov));
        for (field, query) in [("", "alpha"), ("title", "item5"), ("body", "word3")] {
            assert!(hits(&bulk, field, query).is_empty());
            assert_eq!(hits(&bulk, field, query), hits(&each, field, query));
        }
    }
}

#[test]
fn history_maps_match_the_per_document_scans() {
    let (mgr, _governor) = populated(TextStamp::kept(1));
    let key = index_key("col", "body");
    let idx = mgr.indices.get(&key).expect("body index exists");
    let bytes = super::super::retained::history_bytes_by_surrogate(&key, idx);
    let tokens = super::super::versioned::indexed_tokens_by_surrogate(idx, &key);
    assert_eq!(bytes.len(), 200);
    assert_eq!(tokens.len(), 200);
    for (surrogate, held) in &bytes {
        assert_eq!(
            tokens[surrogate],
            super::super::versioned::indexed_tokens(idx, &key, Surrogate(*surrogate))
        );
        assert_eq!(
            *held,
            super::super::retained::history_bytes_in(&key, idx, Surrogate(*surrogate))
        );
    }
}
