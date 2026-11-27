// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, MemoryGovernor};
use nodedb_types::{Value, text_search::TextSearchParams};

use super::{FtsCollectionManager, TextStamp, index_key, test_governor};

fn fields(text: &str) -> HashMap<String, Value> {
    HashMap::from([("body".into(), Value::String(text.into()))])
}

fn row(text: &str) -> Value {
    Value::Object(fields(text))
}

fn allocated(governor: &MemoryGovernor) -> usize {
    governor
        .snapshot()
        .into_iter()
        .find(|entry| entry.engine == EngineId::Fts)
        .unwrap()
        .allocated
}

fn hits(manager: &FtsCollectionManager, collection: &str, query: &str) -> Vec<String> {
    manager
        .search(collection, "", query, 10, &TextSearchParams::default())
        .unwrap()
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect()
}

/// One statement per row: each reserves the same growth, however large the collection is.
#[test]
fn per_write_reservation_does_not_grow_with_the_collection() {
    let governor = test_governor();
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    let mut reserved = Vec::new();
    for n in 0..300u32 {
        let text: Vec<String> = (0..8).map(|t| format!("w{n:05}t{t}")).collect();
        let id = format!("d{n:05}");
        let before = allocated(&governor);
        let (prepared, _) = manager
            .prepare_collection_documents(
                "docs",
                &[(id.as_str(), Some(row(&text.join(" "))))],
                TextStamp::kept(10),
            )
            .unwrap();
        reserved.push(allocated(&governor) - before);
        manager.publish_collection_documents(prepared).unwrap();
    }
    // The first statement also creates both indexes.
    let steady = reserved[1];
    assert!(reserved[0] > steady);
    assert!(
        reserved[1..].iter().all(|bytes| *bytes == steady),
        "per-write reservations: first {steady}, last {}",
        reserved[reserved.len() - 1]
    );
    assert_eq!(hits(&manager, "docs", "w00000t0"), ["d00000"]);
    assert_eq!(hits(&manager, "docs", "w00299t7"), ["d00299"]);
}

/// A step that fails after commit leaves the collection refusing reads and writes.
/// A rebuild from stored rows replaces it and serves the committed row.
#[test]
fn failed_publication_refuses_the_collection_until_a_rebuild() {
    let governor = test_governor();
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    let (first, _) = manager
        .prepare_collection_documents("docs", &[("old", Some(row("alpha")))], TextStamp::kept(10))
        .unwrap();
    manager.publish_collection_documents(first).unwrap();
    let (second, _) = manager
        .prepare_collection_documents("docs", &[("new", Some(row("beta")))], TextStamp::kept(20))
        .unwrap();
    // The fault: the live whole-document index disappears between commit and publication.
    let whole = manager.indices.remove(&index_key("docs", "")).unwrap();
    assert!(manager.publish_collection_documents(second).is_err());
    assert!(
        manager
            .search("docs", "", "beta", 10, &TextSearchParams::default())
            .is_err(),
        "a collection missing a committed row refuses reads"
    );
    assert!(
        manager
            .prepare_collection_documents(
                "docs",
                &[("later", Some(row("gamma")))],
                TextStamp::kept(30)
            )
            .is_err(),
        "a collection missing a committed row refuses staged writes"
    );
    drop(whole);

    let record = manager.current_declaration_record("docs");
    let mut rebuild = manager.begin_replacement("docs", record).unwrap();
    for (id, text) in [("old", "alpha"), ("new", "beta")] {
        let surrogate = manager.reserve_surrogate("docs", id).unwrap();
        rebuild
            .index_document_fields(id, surrogate, &fields(text))
            .unwrap();
    }
    manager.publish_replacement(rebuild).unwrap();
    assert_eq!(hits(&manager, "docs", "beta"), ["new"]);
    assert_eq!(hits(&manager, "docs", "alpha"), ["old"]);
}

/// A second statement on a collection waits for the first to publish.
/// Statements on other collections of the same commit share surrogates by document id.
#[test]
fn unpublished_statements_never_stage_against_each_other() {
    let mut manager = FtsCollectionManager::new(test_governor());
    let (docs, _) = manager
        .prepare_collection_documents("docs", &[("a", Some(row("alpha")))], TextStamp::kept(10))
        .unwrap();
    assert!(
        manager
            .prepare_collection_documents("docs", &[("b", Some(row("beta")))], TextStamp::kept(10))
            .is_err()
    );
    let (notes, _) = manager
        .prepare_collection_documents(
            "notes",
            &[("a", Some(row("gamma"))), ("c", Some(row("delta")))],
            TextStamp::kept(10),
        )
        .unwrap();
    manager.publish_collection_documents(docs).unwrap();
    manager.publish_collection_documents(notes).unwrap();
    assert_eq!(hits(&manager, "docs", "alpha"), ["a"]);
    assert_eq!(hits(&manager, "notes", "gamma"), ["a"]);
    assert_eq!(hits(&manager, "notes", "delta"), ["c"]);
    let surrogates = [
        manager.lookup_surrogate("a").unwrap(),
        manager.lookup_surrogate("c").unwrap(),
    ];
    assert_ne!(surrogates[0], surrogates[1]);

    let (later, _) = manager
        .prepare_collection_documents("docs", &[("b", Some(row("beta")))], TextStamp::kept(20))
        .unwrap();
    manager.publish_collection_documents(later).unwrap();
    assert_eq!(hits(&manager, "docs", "beta"), ["b"]);
}
