// SPDX-License-Identifier: BUSL-1.1

use super::CrdtEngine;
use crate::engine::crdt::engine::test_support::{crdt_memory, publish};
use crate::error::LiteError;
use loro::LoroValue;

#[test]
fn create_engine() {
    let engine = CrdtEngine::new(1).unwrap();
    assert_eq!(engine.peer_id(), 1);
    assert_eq!(engine.pending_count(), 0);
}

#[test]
fn snapshot_and_restore() {
    let mut engine1 = CrdtEngine::new(1).unwrap();
    engine1
        .upsert(
            "docs",
            "d1",
            &[("title", LoroValue::String("Hello".into()))],
        )
        .unwrap();
    engine1
        .upsert(
            "docs",
            "d2",
            &[("title", LoroValue::String("World".into()))],
        )
        .unwrap();

    let snapshot = engine1.export_snapshot("docs").unwrap();
    assert!(!snapshot.is_empty());

    let engine2 = CrdtEngine::from_snapshot(2, "docs", &snapshot).unwrap();
    assert!(engine2.exists("docs", "d1"));
    assert!(engine2.exists("docs", "d2"));
}

#[test]
fn import_remote_deltas() {
    let mut engine1 = CrdtEngine::new(1).unwrap();
    engine1
        .upsert("items", "i1", &[("val", LoroValue::I64(42))])
        .unwrap();

    // Export engine1's state as a snapshot and import into engine2.
    let snapshot = engine1.export_snapshot("items").unwrap();
    let mut engine2 = CrdtEngine::new(2).unwrap();
    let unit = engine2
        .prepare_remote_import("items", &snapshot, crdt_memory())
        .unwrap();
    assert!(
        unit.changed_ids().eq(["i1"]),
        "the import must report the row it created"
    );
    assert!(
        !engine2.exists("items", "i1"),
        "the fork leaves the row unpublished"
    );
    assert_eq!(engine2.pending_count(), 0, "a remote import queues nothing");
    publish(&mut engine2, unit);

    assert!(engine2.exists("items", "i1"));
    assert_eq!(engine2.pending_count(), 0);
}

#[test]
fn restoring_a_row_absent_at_the_version_is_an_undefined_object() {
    let mut engine = CrdtEngine::new(1).unwrap();
    engine
        .upsert("notes", "a", &[("v", LoroValue::I64(1))])
        .unwrap();
    let pending_before = engine.pending_count();

    let err = engine
        .restore_to_version("notes", "a", &loro::VersionVector::default())
        .unwrap_err();

    assert!(matches!(err, LiteError::UndefinedObject { .. }), "{err:?}");
    assert_eq!(
        nodedb_types::error::NodeDbError::from(err).code(),
        nodedb_types::error::ErrorCode::UNDEFINED_OBJECT
    );
    assert_eq!(engine.pending_count(), pending_before);
}

#[test]
fn a_restore_joins_the_sync_queue() {
    let mut engine = CrdtEngine::new(1).unwrap();
    engine
        .upsert("notes", "a", &[("v", LoroValue::I64(1))])
        .unwrap();
    let version = engine.state("notes").unwrap().oplog_version_vector();
    engine
        .upsert("notes", "a", &[("v", LoroValue::I64(2))])
        .unwrap();

    let delta = engine.restore_to_version("notes", "a", &version).unwrap();

    assert!(!delta.is_empty());
    assert_eq!(
        engine.read_field("notes", "a", "v"),
        Some(LoroValue::I64(1))
    );
    assert_eq!(engine.pending_count(), 3);
    let peer = nodedb_crdt::CrdtState::new(CrdtEngine::collection_peer_id(2, "notes")).unwrap();
    for pending in engine.pending_deltas() {
        peer.import(&pending.delta_bytes).unwrap();
    }
    assert_eq!(peer.read_field("notes", "a", "v"), Some(LoroValue::I64(1)));
}

#[test]
fn restoring_in_an_absent_collection_is_an_undefined_object() {
    let mut engine = CrdtEngine::new(1).unwrap();
    let err = engine
        .restore_to_version("missing", "a", &loro::VersionVector::default())
        .unwrap_err();
    assert!(matches!(err, LiteError::UndefinedObject { .. }), "{err:?}");
    assert!(engine.state("missing").is_none());
}
