// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor};
use nodedb_types::{Surrogate, Value, text_search::TextSearchParams};

use super::{DENSE_SLOT_BYTES, ROW_METADATA_BYTES, RetainedIndex, history_bytes_in, posting_cost};
use crate::engine::fts::manager::{FtsCollectionManager, TextStamp, index_key, resident_index};
use crate::error::LiteError;

fn fts_allocated(governor: &MemoryGovernor) -> usize {
    governor
        .snapshot()
        .into_iter()
        .find(|entry| entry.engine == EngineId::Fts)
        .unwrap()
        .allocated
}

#[test]
fn posting_cost_scales_by_distinct_term_and_extra_positions() {
    assert_eq!(posting_cost(5, 1), Some(64 + 10));
    assert_eq!(posting_cost(5, 4), Some(64 + 10 + 3 * 8));
    assert_eq!(posting_cost(5, 0), Some(0));
}

#[test]
fn dense_surrogate_growth_is_reserved_before_writes() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 1024 * 1024,
            engine_limits: EngineLimits::uniform(4096),
        })
        .unwrap(),
    );
    let mut lease = RetainedIndex::default();
    lease
        .reserve_base(Arc::clone(&governor), &index_key("docs", ""))
        .unwrap();
    lease
        .reserve_write(
            Arc::clone(&governor),
            &index_key("docs", ""),
            Surrogate(1),
            &["x".into()],
        )
        .unwrap();
    assert!(matches!(
        lease.reserve_write(
            Arc::clone(&governor),
            &index_key("docs", ""),
            Surrogate(1000),
            &["x".into()]
        ),
        Err(LiteError::Backpressure { .. })
    ));
    let used = fts_allocated(&governor);
    lease
        .reserve_write(
            Arc::clone(&governor),
            &index_key("docs", ""),
            Surrogate(1),
            &["x".into()],
        )
        .unwrap();
    assert_eq!(fts_allocated(&governor), used);
    drop(lease);
    assert_eq!(fts_allocated(&governor), 0);
}

#[test]
fn anchored_term_migration_reuses_leases_and_admits_a_replacement() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 64 * 1024 * 1024,
            engine_limits: EngineLimits::uniform(768 * 1024),
        })
        .unwrap(),
    );
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    for term in 0..12 {
        manager
            .index_document("docs", &format!("anchor{term}"), &format!("word{term:02}"))
            .unwrap();
    }
    let mut warm = None;
    for term in 0..12 {
        let text = format!("word{term:02}");
        for mover in 0..64 {
            manager
                .index_document("docs", &format!("mover{mover}"), &text)
                .unwrap();
        }
        let used = fts_allocated(&governor);
        if let Some(warm) = warm {
            assert_eq!(used, warm);
        } else {
            warm = Some(used);
        }
    }
    for term in 0..12 {
        let hits = manager
            .search(
                "docs",
                "",
                &format!("word{term:02}"),
                100,
                &TextSearchParams::default(),
            )
            .unwrap();
        assert!(hits.iter().any(|hit| hit.doc_id == format!("anchor{term}")));
    }
    let mut candidate = manager
        .begin_replacement("docs", manager.current_declaration_record("docs"))
        .unwrap();
    for term in 0..12 {
        let id = format!("anchor{term}");
        let surrogate = manager.reserve_surrogate("docs", &id).unwrap();
        candidate
            .index_document_fields(
                &id,
                surrogate,
                &HashMap::from([("body".into(), Value::String(format!("word{term:02}")))]),
            )
            .unwrap();
    }
    for mover in 0..64 {
        let id = format!("mover{mover}");
        let surrogate = manager.reserve_surrogate("docs", &id).unwrap();
        candidate
            .index_document_fields(
                &id,
                surrogate,
                &HashMap::from([("body".into(), Value::String("word11".into()))]),
            )
            .unwrap();
    }
    manager.publish_replacement(candidate).unwrap();
    assert_eq!(
        manager
            .search("docs", "body", "word11", 100, &TextSearchParams::default())
            .unwrap()
            .len(),
        65
    );
}

#[test]
fn restored_identical_rows_keep_credit_while_token_diversification_reserves_growth() {
    let governor = crate::engine::fts::manager::test_governor();
    let index = resident_index(Arc::clone(&governor));
    let tokens = index
        .analyze_for_collection(0, 0, "docs", "abcdef")
        .unwrap();
    index
        .index_analyzed_document(0, 0, "docs", Surrogate(1), &tokens)
        .unwrap();
    let mut lease =
        RetainedIndex::restored(Arc::clone(&governor), &index_key("docs", ""), &index).unwrap();
    let before = fts_allocated(&governor);
    assert_eq!(
        history_bytes_in(&index_key("docs", ""), &index, Surrogate(1)),
        ROW_METADATA_BYTES + posting_cost(6, 1).unwrap() + 512
    );
    lease
        .reserve_write(
            Arc::clone(&governor),
            &index_key("docs", ""),
            Surrogate(1),
            &tokens,
        )
        .unwrap();
    assert_eq!(fts_allocated(&governor), before);
    let diverse = index
        .analyze_for_collection(0, 0, "docs", "ab cde")
        .unwrap();
    assert!(diverse.len() > tokens.len());
    lease
        .reserve_write(
            Arc::clone(&governor),
            &index_key("docs", ""),
            Surrogate(1),
            &diverse,
        )
        .unwrap();
    assert!(fts_allocated(&governor) > before);
}

#[test]
fn restored_refuses_when_budget_is_exceeded() {
    let generous = crate::engine::fts::manager::test_governor();
    let index = resident_index(generous);
    let tokens = index
        .analyze_for_collection(0, 0, "docs", "alpha beta gamma delta epsilon")
        .unwrap();
    index
        .index_analyzed_document(0, 0, "docs", Surrogate(10), &tokens)
        .unwrap();
    let tight = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 1024 * 1024,
            engine_limits: EngineLimits::uniform(512),
        })
        .unwrap(),
    );
    assert!(matches!(
        RetainedIndex::restored(Arc::clone(&tight), &index_key("docs", ""), &index),
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(fts_allocated(&tight), 0);
}

#[test]
fn whitespace_and_stopwords_charge_no_postings_from_raw_text_size() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 1024 * 1024,
            engine_limits: EngineLimits::uniform(4096),
        })
        .unwrap(),
    );
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    manager
        .index_document("docs", "id", &" ".repeat(16384))
        .unwrap();
    let base = fts_allocated(&governor);
    manager
        .index_document("docs", "id", &"the and ".repeat(2048))
        .unwrap();
    assert_eq!(fts_allocated(&governor), base);
    assert!(
        manager.indices[&index_key("docs", "")]
            .memtable()
            .is_empty()
    );
}

#[test]
fn overwrite_shrink_empty_write_and_unversioned_delete_reclaim_live_bytes() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 16 * 1024 * 1024,
            engine_limits: EngineLimits::uniform(256 * 1024),
        })
        .unwrap(),
    );
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    let many_words = (0..100)
        .map(|i| format!("term{i:03}"))
        .collect::<Vec<_>>()
        .join(" ");
    manager
        .index_document_fields_at(
            "docs",
            "d1",
            &HashMap::from([("body".into(), Value::String(many_words))]),
            TextStamp::UNVERSIONED,
        )
        .unwrap();
    let large = fts_allocated(&governor);

    // Overwriting with a single word reclaims almost all live row bytes.
    manager
        .index_document_fields_at(
            "docs",
            "d1",
            &HashMap::from([("body".into(), Value::String("tiny".into()))]),
            TextStamp::UNVERSIONED,
        )
        .unwrap();
    let small = fts_allocated(&governor);
    assert!(
        small < large / 4,
        "expected shrink: small={small} large={large}"
    );

    // Overwriting with stopword-only text acts like an empty write and releases live row bytes.
    manager
        .index_document_fields_at(
            "docs",
            "d1",
            &HashMap::from([("body".into(), Value::String("the and".into()))]),
            TextStamp::UNVERSIONED,
        )
        .unwrap();
    let empty_doc = fts_allocated(&governor);
    assert!(empty_doc < small);

    // Writing again then doing an unversioned delete releases back to base.
    manager
        .index_document_fields_at(
            "docs",
            "d1",
            &HashMap::from([("body".into(), Value::String("tiny".into()))]),
            TextStamp::UNVERSIONED,
        )
        .unwrap();
    manager
        .remove_document_fields_at("docs", "d1", TextStamp::UNVERSIONED)
        .unwrap();
    assert_eq!(fts_allocated(&governor), empty_doc);
}

#[test]
fn bitemporal_purge_releases_kept_history_and_dense_slots() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 16 * 1024 * 1024,
            engine_limits: EngineLimits::uniform(256 * 1024),
        })
        .unwrap(),
    );
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    let doc =
        |text: &str| Value::Object(HashMap::from([("body".into(), Value::String(text.into()))]));
    let (p1, _) = manager
        .prepare_collection_documents("docs", &[("a", Some(doc("alpha")))], TextStamp::kept(10))
        .unwrap();
    manager.publish_collection_documents(p1).unwrap();
    let after_first = fts_allocated(&governor);

    let (p2, _) = manager
        .prepare_collection_documents("docs", &[("a", Some(doc("beta")))], TextStamp::kept(20))
        .unwrap();
    manager.publish_collection_documents(p2).unwrap();
    assert!(fts_allocated(&governor) > after_first);

    // Horizon purge releases ended version at 20.
    let dropped = manager
        .purge_versions_below(&|col| (col == "docs").then_some(25), i64::MIN)
        .unwrap();
    assert_eq!(dropped, 2);
    // Live version changed from "alpha" (5) to "beta" (4), shrinking by 2 bytes per index.
    assert!(fts_allocated(&governor) <= after_first);

    // StepChange::Purge removes the remaining live text and drops dense slots too.
    let purge = manager.purge_document("docs", "a").unwrap();
    manager.publish_collection_documents(purge).unwrap();
    let key_whole = index_key("docs", "");
    let key_body = index_key("docs", "body");
    let expected_base = (1024 + key_whole.name_bytes() * 4) + (1024 + key_body.name_bytes() * 4);
    assert_eq!(fts_allocated(&governor), expected_base);
    assert_eq!(DENSE_SLOT_BYTES, 8);
}

#[test]
fn candidate_budget_refusal_preserves_prior_search_and_releases_private_credit() {
    let governor = Arc::new(
        MemoryGovernor::new(GovernorConfig {
            global_ceiling: 1024 * 1024,
            engine_limits: EngineLimits::uniform(4096),
        })
        .unwrap(),
    );
    let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
    manager.index_document("docs", "id", "alpha").unwrap();
    let prior = fts_allocated(&governor);
    let mut candidate = manager
        .begin_replacement("docs", manager.current_declaration_record("docs"))
        .unwrap();
    let surrogate = manager.reserve_surrogate("docs", "id").unwrap();
    assert!(matches!(
        candidate.index_document_fields(
            "id",
            surrogate,
            &HashMap::from([(
                "body".into(),
                Value::String("beta gamma delta epsilon zeta eta theta iota".into())
            )])
        ),
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(
        manager
            .search("docs", "", "alpha", 10, &TextSearchParams::default())
            .unwrap()
            .len(),
        1
    );
    drop(candidate);
    assert_eq!(fts_allocated(&governor), prior);
}
