// SPDX-License-Identifier: BUSL-1.1

//! Invalid saved queues cannot partially replace live queue bookkeeping.

use std::sync::atomic::Ordering;

use loro::LoroValue;

use super::super::types::PendingDelta;
use super::CrdtEngine;
use crate::error::LiteError;

fn assert_rejected_without_mutation(
    restore: impl FnOnce(&mut CrdtEngine) -> Result<(), LiteError>,
) {
    let mut engine = CrdtEngine::new(7).unwrap();
    let first = engine
        .upsert("docs", "a", &[("v", LoroValue::I64(1))])
        .unwrap();
    engine
        .upsert("docs", "b", &[("v", LoroValue::I64(2))])
        .unwrap();
    engine.acknowledge(first);
    let queue = engine.serialize_pending_deltas().unwrap();
    let maximum = engine.pending_max_mutation_id();
    let next = engine.next_mutation_id.load(Ordering::Relaxed);
    let dirty = engine.unpersisted_deltas.clone();
    let retired = engine.retired_deltas.clone();
    let revision = engine.delta_revision;
    assert!(matches!(
        restore(&mut engine),
        Err(LiteError::Corrupted { .. })
    ));
    assert_eq!(engine.serialize_pending_deltas().unwrap(), queue);
    assert_eq!(engine.pending_max_mutation_id(), maximum);
    assert_eq!(engine.next_mutation_id.load(Ordering::Relaxed), next);
    assert_eq!(engine.unpersisted_deltas, dirty);
    assert_eq!(engine.retired_deltas, retired);
    assert_eq!(engine.delta_revision, revision);
}

fn saved_delta(mutation_id: u64) -> PendingDelta {
    PendingDelta {
        mutation_id,
        collection: "docs".into(),
        document_id: "saved".into(),
        delta_bytes: vec![1, 2, 3],
        seq: 8,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        history_ordinal: None,
        local_intent: None,
    }
}

#[test]
fn malformed_and_wrong_shape_legacy_blobs_leave_the_existing_queue_intact() {
    for bytes in [vec![0xc1], zerompk::to_msgpack_vec(&17u64).unwrap()] {
        assert_rejected_without_mutation(|engine| engine.restore_pending_deltas(&bytes));
    }
}

#[test]
fn exhausted_legacy_mutation_counter_leaves_the_existing_queue_intact() {
    let bytes = zerompk::to_msgpack_vec(&vec![saved_delta(u64::MAX)]).unwrap();
    assert_rejected_without_mutation(|engine| engine.restore_pending_deltas(&bytes));
}

#[test]
fn malformed_incremental_records_and_exhausted_counters_leave_the_existing_queue_intact() {
    let first = saved_delta(11);
    let valid = (
        CrdtEngine::delta_storage_key(11),
        CrdtEngine::serialize_delta(&first).unwrap(),
    );
    let invalid = (CrdtEngine::delta_storage_key(12), vec![0xc1]);
    assert_rejected_without_mutation(|engine| {
        engine.restore_pending_deltas_incremental(&[valid, invalid], false)
    });
    for allow_discard in [false, true] {
        let delta = saved_delta(u64::MAX);
        let entry = (
            CrdtEngine::delta_storage_key(u64::MAX),
            CrdtEngine::serialize_delta(&delta).unwrap(),
        );
        assert_rejected_without_mutation(|engine| {
            engine.restore_pending_deltas_incremental(&[entry], allow_discard)
        });
    }
}

#[test]
fn valid_legacy_restore_marks_every_entry_dirty_and_restores_the_exact_next_counter() {
    let bytes = zerompk::to_msgpack_vec(&vec![saved_delta(11), saved_delta(23)]).unwrap();
    let mut engine = CrdtEngine::new(7).unwrap();
    engine.restore_pending_deltas(&bytes).unwrap();
    assert_eq!(engine.pending_max_mutation_id(), 23);
    assert_eq!(engine.next_mutation_id.load(Ordering::Relaxed), 24);
    assert_eq!(engine.pending_deltas_needing_write().count(), 2);
    assert_eq!(engine.serialize_pending_deltas().unwrap(), bytes);
}
