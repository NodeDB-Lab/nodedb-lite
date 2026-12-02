// SPDX-License-Identifier: BUSL-1.1

//! Queue maxima and deletion receipts follow actual published entries.

use super::CrdtEngine;
use loro::LoroValue;

#[test]
fn out_of_order_acknowledgements_lower_the_cached_maximum_only_when_the_tail_retires() {
    let mut engine = CrdtEngine::new(7).unwrap();
    let mut ids = Vec::new();
    for id in ["a", "b", "c"] {
        ids.push(
            engine
                .upsert("docs", id, &[("v", LoroValue::I64(1))])
                .unwrap(),
        );
    }
    assert_eq!(engine.pending_max_mutation_id(), ids[2]);
    engine.acknowledge(ids[1]);
    assert_eq!(engine.pending_max_mutation_id(), ids[2]);
    engine.acknowledge(ids[2]);
    assert_eq!(engine.pending_max_mutation_id(), ids[0]);
    engine.acknowledge(ids[0]);
    assert_eq!(engine.pending_max_mutation_id(), 0);
    let retirements: Vec<_> = engine.pending_retirements().collect();
    engine.acknowledge(ids[2]);
    assert_eq!(engine.pending_retirements().count(), retirements.len());
    engine.mark_pending_retirements_persisted(retirements);
    assert_eq!(engine.pending_retirements().count(), 0);
}

#[test]
fn discarded_deletion_receipts_preserve_retirements_and_late_removals_survive_earlier_receipts() {
    let mut engine = CrdtEngine::new(7).unwrap();
    let first = engine
        .upsert("docs", "a", &[("v", LoroValue::I64(1))])
        .unwrap();
    let second = engine
        .upsert("docs", "b", &[("v", LoroValue::I64(2))])
        .unwrap();
    engine.acknowledge(first);
    let discarded: Vec<_> = engine.pending_retirements().collect();
    drop(discarded);
    let receipt: Vec<_> = engine.pending_retirements().collect();
    assert_eq!(receipt.len(), 1);
    engine.acknowledge(second);
    engine.mark_pending_retirements_persisted(receipt);
    let late: Vec<_> = engine.pending_retirements().map(|(id, _)| id).collect();
    assert_eq!(late, [second]);
    let old_receipt: Vec<_> = engine.pending_retirements().collect();
    engine.mark_deltas_retired([second]);
    engine.mark_pending_retirements_persisted(old_receipt);
    assert_eq!(engine.pending_retirements().count(), 1);
}

#[test]
fn dropping_forgetting_clearing_and_rotating_track_retired_keys_and_current_maxima() {
    let mut engine = CrdtEngine::new(7).unwrap();
    let first = engine
        .upsert("one", "a", &[("v", LoroValue::I64(1))])
        .unwrap();
    let second = engine
        .upsert("two", "b", &[("v", LoroValue::I64(2))])
        .unwrap();
    engine.drop_pending(second);
    assert_eq!(engine.pending_max_mutation_id(), first);
    engine.forget_collection("one").unwrap();
    assert_eq!(engine.pending_max_mutation_id(), 0);
    let third = engine
        .upsert("two", "c", &[("v", LoroValue::I64(3))])
        .unwrap();
    engine.rotate_peer_id(9).unwrap();
    assert_eq!(
        engine.state_peer_id("one"),
        Some(CrdtEngine::collection_peer_id(9, "one"))
    );
    assert!(engine.list_ids("one").is_empty());
    assert!(
        engine
            .pending_deltas()
            .iter()
            .all(|delta| delta.collection != "one")
    );
    assert!(engine.pending_retirements().any(|(id, _)| id == third));
    assert!(engine.pending_max_mutation_id() > third);
    assert_eq!(
        engine.pending_deltas_needing_write().count(),
        engine.pending_count()
    );
    engine.clear_pending_deltas();
    assert_eq!(engine.pending_max_mutation_id(), 0);
    assert_eq!(engine.pending_count(), 0);
    assert!(engine.pending_retirements().count() >= 3);
}
