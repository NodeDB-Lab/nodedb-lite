// SPDX-License-Identifier: BUSL-1.1

use super::{AffectedRows, CrdtEngine, Rollback};
use crate::error::LiteError;
use loro::LoroValue;

#[test]
fn collection_operation_error_reconciles_remaining_rows() {
    let mut engine = CrdtEngine::new(1).unwrap();
    for id in ["*", "b"] {
        engine
            .upsert("docs", id, &[("value", LoroValue::I64(1))])
            .unwrap();
    }
    let result: Result<((), u64), LiteError> = engine.capture_affected(
        "docs",
        "*",
        AffectedRows::Collection,
        Rollback::Keep,
        "clear collection",
        |state| {
            state.delete("docs", "b").unwrap();
            Err(LiteError::Storage {
                detail: "injected collection error".into(),
            })
        },
    );
    assert!(
        matches!(result, Err(LiteError::Storage { detail }) if detail == "injected collection error")
    );
    assert_eq!(engine.live_ids_page("docs", None, 10, 10).unwrap(), ["*"]);
    assert_eq!(
        engine.pending_count(),
        3,
        "the delete committed before the error reaches the sync queue"
    );
}

fn string(value: &str) -> LoroValue {
    LoroValue::String(value.to_string().into())
}

/// A page row with scalar field `a` and a block list under `blocks`.
fn engine_with_block_page() -> CrdtEngine {
    let mut engine = CrdtEngine::new(1).unwrap();
    engine.upsert("pages", "p", &[("a", string("x"))]).unwrap();
    let block = std::collections::HashMap::from([(
        "t".to_string(),
        nodedb_types::Value::String("b0".into()),
    )]);
    engine
        .list_insert("pages", "p", "blocks", 0, &block)
        .unwrap();
    engine
}

/// Replay every pending delta into a fresh peer and read the page row.
fn replayed_page(engine: &CrdtEngine) -> Option<LoroValue> {
    let peer = nodedb_crdt::CrdtState::new(CrdtEngine::collection_peer_id(2, "pages")).unwrap();
    for delta in engine.pending_deltas() {
        peer.import(&delta.delta_bytes).unwrap();
    }
    peer.read_row("pages", "p")
}

fn assert_refused_write_leaves_row_unchanged(
    write: impl FnOnce(&mut CrdtEngine) -> Result<u64, LiteError>,
) {
    let mut engine = engine_with_block_page();
    let before = engine.read("pages", "p");
    let pending_before = engine.pending_count();

    let err = write(&mut engine).unwrap_err();

    assert!(
        matches!(&err, LiteError::TypeMismatch { collection, .. } if collection == "pages"),
        "{err:?}"
    );
    assert_eq!(engine.read("pages", "p"), before);
    assert_eq!(
        engine.pending_count(),
        pending_before + 1,
        "the partial write and its undo reach the sync queue as one delta"
    );
    assert_eq!(replayed_page(&engine), before);
}

#[test]
fn a_refused_set_fields_leaves_the_row_unchanged_on_every_replica() {
    assert_refused_write_leaves_row_unchanged(|engine| {
        engine.set_fields("pages", "p", &[("a", string("y")), ("blocks", string("z"))])
    });
}

#[test]
fn a_refused_upsert_leaves_the_row_unchanged_on_every_replica() {
    assert_refused_write_leaves_row_unchanged(|engine| {
        engine.upsert(
            "pages",
            "p",
            &[("n", string("new")), ("blocks", string("z"))],
        )
    });
}

#[test]
fn a_write_refused_before_its_first_operation_enqueues_nothing() {
    let mut engine = engine_with_block_page();
    let pending_before = engine.pending_count();
    let err = engine
        .set_fields("pages", "p", &[("blocks", string("z"))])
        .unwrap_err();
    assert!(matches!(err, LiteError::TypeMismatch { .. }), "{err:?}");
    assert_eq!(engine.pending_count(), pending_before);
}

#[test]
fn a_successful_write_after_a_refused_one_enqueues_one_delta() {
    let mut engine = engine_with_block_page();
    engine
        .set_fields("pages", "p", &[("a", string("y")), ("blocks", string("z"))])
        .unwrap_err();
    let pending_before = engine.pending_count();

    let mutation_id = engine
        .set_fields("pages", "p", &[("a", string("y"))])
        .unwrap();

    assert_ne!(mutation_id, 0);
    assert_eq!(engine.pending_count(), pending_before + 1);
    assert_eq!(
        replayed_page(&engine),
        engine.read("pages", "p"),
        "a fresh peer converges on the written row"
    );
}

#[test]
fn upsert_generates_delta() {
    let mut engine = CrdtEngine::new(1).unwrap();
    let mid = engine
        .upsert(
            "users",
            "u1",
            &[("name", LoroValue::String("Alice".into()))],
        )
        .unwrap();

    assert_eq!(mid, 1);
    assert_eq!(engine.pending_count(), 1);
    assert!(!engine.pending_deltas()[0].delta_bytes.is_empty());
}

#[test]
fn delete_generates_delta() {
    let mut engine = CrdtEngine::new(1).unwrap();
    engine
        .upsert("users", "u1", &[("name", LoroValue::String("X".into()))])
        .unwrap();
    let mid = engine.delete("users", "u1").unwrap();

    assert_eq!(mid, 2); // Second mutation.
    assert_eq!(engine.pending_count(), 2);
    assert!(!engine.exists("users", "u1"));
}

/// A delta must be applicable on its own. The receiver stores documents per
/// collection, so a delta for `probe` whose causal predecessors were written
/// to `signals` can never be applied there — those predecessors never arrive
/// and the row is silently lost. Writing the collections interleaved and
/// replaying only `probe`'s deltas into a fresh document reproduces exactly
/// that: under a single shared oplog the second delta is causally incomplete
/// and row "b" never materializes.
#[test]
fn interleaved_collection_writes_export_self_contained_deltas() {
    const PEER: u64 = 7;

    let mut engine = CrdtEngine::new(PEER).unwrap();
    engine
        .upsert("probe", "a", &[("v", LoroValue::I64(1))])
        .unwrap();
    engine
        .upsert("signals", "s1", &[("v", LoroValue::I64(2))])
        .unwrap();
    engine
        .upsert("probe", "b", &[("v", LoroValue::I64(3))])
        .unwrap();

    let probe_deltas: Vec<Vec<u8>> = engine
        .pending_deltas()
        .iter()
        .filter(|d| d.collection == "probe")
        .map(|d| d.delta_bytes.clone())
        .collect();
    assert_eq!(probe_deltas.len(), 2, "one delta per probe row");

    // The receiver only ever sees this collection's deltas.
    let receiver =
        nodedb_crdt::CrdtState::new(CrdtEngine::collection_peer_id(PEER, "probe")).unwrap();
    for bytes in &probe_deltas {
        receiver.import(bytes).unwrap();
    }

    assert!(receiver.row_exists("probe", "a"));
    assert!(
        receiver.row_exists("probe", "b"),
        "second probe delta was causally incomplete; row 'b' was lost"
    );
}
