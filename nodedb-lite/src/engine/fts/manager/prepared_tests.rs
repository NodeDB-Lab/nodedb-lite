// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
use nodedb_types::{Value, text_search::TextSearchParams};

use super::{FtsCollectionManager, TextStamp, test_governor};

fn fields(text: &str) -> HashMap<String, Value> {
    HashMap::from([("body".into(), Value::String(text.into()))])
}

fn row(text: &str) -> Value {
    Value::Object(fields(text))
}

fn hits(manager: &FtsCollectionManager, query: &str) -> Vec<String> {
    manager
        .search("docs", "", query, 10, &TextSearchParams::default())
        .unwrap()
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect()
}

fn allocated(governor: &MemoryGovernor) -> usize {
    governor
        .snapshot()
        .into_iter()
        .find(|entry| entry.engine == EngineId::Fts)
        .unwrap()
        .allocated
}

#[test]
fn prepared_collection_preserves_untouched_documents_and_historical_tokens() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .index_document_fields_at("docs", "changed", &fields("alpha"), TextStamp::kept(10))
        .unwrap();
    manager
        .index_document_fields_at("docs", "changed", &fields("beta"), TextStamp::kept(20))
        .unwrap();
    manager
        .index_document_fields_at("docs", "untouched", &fields("delta"), TextStamp::kept(10))
        .unwrap();
    let (candidate, _) = manager
        .prepare_collection_documents(
            "docs",
            &[("changed", Some(row("gamma")))],
            TextStamp::kept(30),
        )
        .unwrap();
    assert_eq!(hits(&manager, "beta"), ["changed"]);
    manager.publish_collection_documents(candidate).unwrap();
    assert_eq!(hits(&manager, "gamma"), ["changed"]);
    assert_eq!(hits(&manager, "delta"), ["untouched"]);
    assert!(hits(&manager, "beta").is_empty());
    let surrogate = manager.lookup_surrogate("changed").unwrap();
    for (at, expected) in [(15, "alpha"), (25, "beta")] {
        let view = super::versioned::cut_view_at(
            "docs",
            &manager.indices[&super::index_key("docs", "")],
            &super::index_key("docs", ""),
            at,
        )
        .unwrap()
        .unwrap();
        assert_eq!(view.doc(surrogate).unwrap().tokens, [expected]);
    }
}

#[test]
fn discarded_collection_releases_credit_without_assigning_live_surrogates() {
    let governor = test_governor();
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    manager
        .index_document_fields_at("docs", "old", &fields("alpha"), TextStamp::kept(10))
        .unwrap();
    let before = allocated(&governor);
    let next = manager.next_surrogate;
    let (candidate, _) = manager
        .prepare_collection_documents("docs", &[("new", Some(row("beta")))], TextStamp::kept(20))
        .unwrap();
    assert!(allocated(&governor) > before);
    assert!(manager.lookup_surrogate("new").is_none());
    drop(candidate);
    assert_eq!(allocated(&governor), before);
    assert_eq!(manager.next_surrogate, next);
    assert_eq!(hits(&manager, "alpha"), ["old"]);
}

#[test]
fn prepared_text_indexes_top_level_strings_without_nested_text() {
    let mut manager = FtsCollectionManager::new(test_governor());
    let fields = HashMap::from([
        ("native_text".into(), Value::String("directword".into())),
        (
            "nested".into(),
            Value::Object(HashMap::from([(
                "text".into(),
                Value::String("nestedword".into()),
            )])),
        ),
        (
            "list".into(),
            Value::Array(vec![Value::String("listword".into())]),
        ),
    ]);
    let (candidate, outbound) = manager
        .prepare_collection_documents(
            "docs",
            &[("new", Some(Value::Object(fields)))],
            TextStamp::kept(10),
        )
        .unwrap();
    assert_eq!(outbound[0].1, [("native_text".into(), "directword".into())]);
    manager.publish_collection_documents(candidate).unwrap();
    assert_eq!(hits(&manager, "directword"), ["new"]);
    assert!(hits(&manager, "nestedword").is_empty());
    assert!(hits(&manager, "listword").is_empty());
}

#[test]
fn prepared_memory_refusal_preserves_live_search_and_credit() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 1024 * 1024,
            engine_limits: EngineLimits::uniform(8192),
        })
        .unwrap(),
    );
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    manager
        .index_document_fields_at("docs", "old", &fields("alpha"), TextStamp::kept(10))
        .unwrap();
    let before = allocated(&governor);
    let result = manager.prepare_collection_documents(
        "docs",
        &[("new", Some(row(&"beta ".repeat(10000))))],
        TextStamp::kept(20),
    );
    assert!(result.is_err());
    drop(result);
    assert_eq!(allocated(&governor), before);
    assert_eq!(hits(&manager, "alpha"), ["old"]);
    assert!(manager.lookup_surrogate("new").is_none());
}

#[test]
fn prepared_unknown_analyzer_uses_standard_fallback_without_changing_live_policy() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .index_document_fields("docs", "old", &fields("alpha"))
        .unwrap();
    manager
        .collection_analyzers
        .insert("docs".into(), "unknown_analyzer".into());
    let (candidate, _) = manager
        .prepare_collection_documents(
            "docs",
            &[(
                "new",
                Some(Value::Object(HashMap::from([(
                    "new_field".into(),
                    Value::String("beta".into()),
                )]))),
            )],
            TextStamp::kept(20),
        )
        .unwrap();
    assert_eq!(hits(&manager, "alpha"), ["old"]);
    assert!(hits(&manager, "beta").is_empty());
    assert_eq!(manager.collection_analyzers["docs"], "unknown_analyzer");
    assert!(manager.lookup_surrogate("new").is_none());
    manager.publish_collection_documents(candidate).unwrap();
    assert_eq!(hits(&manager, "alpha"), ["old"]);
    assert_eq!(hits(&manager, "beta"), ["new"]);
    assert_eq!(manager.collection_analyzers["docs"], "unknown_analyzer");
}

#[test]
fn prepared_publication_preserves_system_postings_policy_and_origin_mappings() {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .collection_analyzers
        .insert("docs".into(), "standard".into());
    manager
        .collection_fuzzy_defaults
        .insert("docs".into(), true);
    manager
        .index_field("docs", "_geohash", "old", "u4pruy")
        .unwrap();
    let (candidate, _) = manager
        .prepare_collection_documents(
            "docs",
            &[("new", Some(row("database")))],
            TextStamp::kept(10),
        )
        .unwrap();
    manager.register_origin_surrogate(nodedb_types::Surrogate(42), "old");
    manager.publish_collection_documents(candidate).unwrap();
    assert_eq!(manager.collection_analyzers["docs"], "standard");
    assert!(manager.collection_fuzzy_defaults["docs"]);
    assert_eq!(manager.origin_surrogate_to_doc_id[&42], "old");
    assert_eq!(
        manager
            .search(
                "docs",
                "_geohash",
                "u4pruy",
                10,
                &TextSearchParams::default()
            )
            .unwrap()
            .len(),
        1
    );
    assert_eq!(hits(&manager, "databse"), ["new"]);
}

#[test]
fn prepared_versions_preserve_native_ordinals_and_geohash_history() {
    use super::PreparedTextRow;
    let mut manager = FtsCollectionManager::new(test_governor());
    let first = row("alpha");
    let second = row("beta");
    // Spatial profiles generate eight-character geohashes through the shared encoder.
    let (candidate, _) = manager
        .prepare_collection_versions(
            "docs",
            &[
                PreparedTextRow {
                    id: "a",
                    body: Some(&first),
                    stamp: TextStamp::kept(10),
                    geohash: Some(Some("u4pruydq")),
                },
                PreparedTextRow {
                    id: "a",
                    body: Some(&second),
                    stamp: TextStamp::kept(30),
                    geohash: Some(Some("u4pruydr")),
                },
                PreparedTextRow {
                    id: "a",
                    body: None,
                    stamp: TextStamp::kept(50),
                    geohash: Some(None),
                },
            ],
            true,
        )
        .unwrap();
    assert!(manager.lookup_surrogate("a").is_none());
    manager.publish_collection_documents(candidate).unwrap();
    assert!(hits(&manager, "beta").is_empty());
    let surrogate = manager.lookup_surrogate("a").unwrap();
    for (field, at, expected) in [
        ("", 20, "alpha"),
        ("", 40, "beta"),
        ("_geohash", 20, "u4pruydq"),
        ("_geohash", 40, "u4pruydr"),
    ] {
        let key = super::index_key("docs", field);
        let view = super::versioned::cut_view_at("docs", &manager.indices[&key], &key, at)
            .unwrap()
            .unwrap();
        assert_eq!(view.doc(surrogate).unwrap().tokens, [expected]);
    }
}

/// The hits of `query` for document `a` at cut `at`.
fn hits_at(manager: &FtsCollectionManager, query: &str, at: i64) -> Vec<String> {
    let allowed = std::collections::HashSet::from(["a".to_owned()]);
    let params = TextSearchParams::default();
    manager
        .search_at(
            "docs",
            "",
            query,
            10,
            super::CutScope {
                params: &params,
                allowed: Some(&allowed),
                at,
            },
        )
        .unwrap()
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect()
}

fn write_a(manager: &mut FtsCollectionManager, text: &str, stamp: TextStamp) {
    let (prepared, _) = manager
        .prepare_collection_documents("docs", &[("a", Some(row(text)))], stamp)
        .unwrap();
    manager.publish_collection_documents(prepared).unwrap();
}

fn roomy_governor() -> Arc<MemoryGovernor> {
    Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 256 * 1024 * 1024,
            engine_limits: EngineLimits::uniform(8 * 1024 * 1024),
        })
        .unwrap(),
    )
}

/// A write that keeps no history still stamps its ordinal: a cut before it
/// misses the new text, and a cut between two writes reads the replaced one.
/// The purge at the horizon drops the replaced text and releases its memory,
/// in a collection that keeps the rest of its history too.
#[test]
fn a_transient_write_stamps_its_ordinal_and_the_purge_releases_its_ended_text() {
    let governor = roomy_governor();
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    write_a(&mut manager, "alpha", TextStamp::transient(10));
    assert!(hits_at(&manager, "alpha", 9).is_empty());
    assert_eq!(hits_at(&manager, "alpha", 10), ["a"]);

    let before = allocated(&governor);
    write_a(&mut manager, "beta", TextStamp::transient(20));
    let charged = allocated(&governor);
    assert!(
        charged > before,
        "the ended text charges its history memory"
    );
    assert_eq!(hits_at(&manager, "alpha", 15), ["a"]);
    assert!(hits_at(&manager, "beta", 15).is_empty());
    assert_eq!(hits_at(&manager, "beta", 20), ["a"]);

    assert_eq!(manager.purge_versions_below(&|_| None, 15).unwrap(), 0);
    assert_eq!(hits_at(&manager, "alpha", 15), ["a"]);
    assert_eq!(
        manager.purge_versions_below(&|_| None, 20).unwrap(),
        2,
        "one ended version in the whole-document and the field index"
    );
    assert!(hits_at(&manager, "alpha", 15).is_empty());
    assert_eq!(hits_at(&manager, "beta", 25), ["a"]);
    let after_purge = allocated(&governor);
    assert!(
        after_purge < before,
        "purge releases history memory ({charged} -> {after_purge}) and overwrite shrinks live memory below {before}"
    );
    let mut fresh = FtsCollectionManager::new(roomy_governor());
    write_a(&mut fresh, "beta", TextStamp::transient(20));
    let fresh_alloc = allocated(&fresh.governor);
    assert_eq!(
        after_purge, fresh_alloc,
        "the purge restores live-only footprint for 'beta'"
    );
}

/// A write that keeps its history survives the transient purge, and its
/// memory stays charged.
#[test]
fn a_kept_write_survives_the_transient_purge() {
    let governor = roomy_governor();
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    write_a(&mut manager, "alpha", TextStamp::kept(10));
    write_a(&mut manager, "beta", TextStamp::kept(20));
    let charged = allocated(&governor);
    assert_eq!(manager.purge_versions_below(&|_| None, 30).unwrap(), 0);
    assert_eq!(hits_at(&manager, "alpha", 15), ["a"]);
    assert_eq!(allocated(&governor), charged);
}

/// An immediate write that keeps no history charges its ended text to a
/// reservation the purge releases.
#[test]
fn an_immediate_transient_write_releases_its_history_at_the_purge() {
    let governor = roomy_governor();
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    manager
        .index_document_fields_at("docs", "a", &fields("alpha"), TextStamp::transient(10))
        .unwrap();
    let before = allocated(&governor);
    manager
        .remove_document_fields_at("docs", "a", TextStamp::transient(20))
        .unwrap();
    assert!(allocated(&governor) > before);
    assert_eq!(hits_at(&manager, "alpha", 15), ["a"]);
    assert!(hits_at(&manager, "alpha", 20).is_empty());
    assert!(
        manager.lookup_surrogate("a").is_some(),
        "the ended text holds the id"
    );
    manager
        .purge_versions_below(&|collection| (collection == "docs").then_some(20), 20)
        .unwrap();
    assert!(hits_at(&manager, "alpha", 15).is_empty());
    assert!(manager.lookup_surrogate("a").is_none());
    let after_purge = allocated(&governor);
    assert!(
        after_purge < before,
        "purge releases history and live row memory ({after_purge} < {before})"
    );
    manager.drop_collection("docs").unwrap();
    assert_eq!(allocated(&governor), 0);
}
