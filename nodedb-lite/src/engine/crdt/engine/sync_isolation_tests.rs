// SPDX-License-Identifier: BUSL-1.1

//! Regression tests ensuring `sync = false` mutations never poison `sync_states`.

use loro::LoroValue;
use nodedb_crdt::{CrdtDeltaPreviewLimits, CrdtState};

use super::CrdtEngine;
use super::row_write::CrdtUnitWrite;
use super::test_support::{crdt_memory, publish};
use crate::engine::crdt::CrdtWriteKind;
use crate::engine::crdt::engine::SyncWriteKind;

fn publish_sync_write(
    engine: &mut CrdtEngine,
    collection: &str,
    doc_id: &str,
    fields: &[(&str, LoroValue)],
    sync: bool,
) -> Option<Vec<u8>> {
    let unit = engine
        .prepare_unit(
            collection,
            &[(doc_id, CrdtUnitWrite::Upsert(fields))],
            sync,
            crdt_memory(),
        )
        .expect("prepare_unit");
    let delta = unit.pending_deltas().first().map(|d| d.delta_bytes.clone());
    publish(engine, unit);
    delta
}

#[test]
fn shape_snapshot_sync_false_does_not_poison_subsequent_sync_deltas() {
    let mut lite = CrdtEngine::new(42).unwrap();
    let origin = CrdtState::new(1).unwrap();

    // 1. Author doc #1 with sync = true -> export delta1 -> apply to Origin.
    let delta1 = publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-carol-offline",
        &[("title", LoroValue::String("Offline".into()))],
        true,
    )
    .expect("delta1");
    let preview1 = origin
        .preview_delta(
            &delta1,
            "crm_deals",
            "deal-carol-offline",
            CrdtDeltaPreviewLimits::default(),
        )
        .expect("origin preview delta1");
    assert_eq!(
        preview1.write_set,
        vec![("crm_deals".into(), "deal-carol-offline".into())]
    );
    origin.import(&delta1).expect("origin import delta1");

    // 2. Apply a ShapeSnapshot row with sync = false on Lite.
    let before_sync_frontiers = lite
        .sync_state("crm_deals")
        .expect("sync state")
        .with_state(|s| s.frontier());
    let no_delta = publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-acme-carol",
        &[("title", LoroValue::String("Acme".into()))],
        false,
    );
    assert!(no_delta.is_none());
    let after_sync_frontiers = lite
        .sync_state("crm_deals")
        .expect("sync state")
        .with_state(|s| s.frontier());
    assert_eq!(
        before_sync_frontiers, after_sync_frontiers,
        "sync = false must leave sync_states frontiers untouched"
    );
    assert!(lite.exists("crm_deals", "deal-acme-carol"));

    // 3. Author doc #2 with sync = true -> export delta2 -> Origin preview MUST succeed.
    let delta2 = publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-carol-post-expiry",
        &[("title", LoroValue::String("PostExpiry".into()))],
        true,
    )
    .expect("delta2");
    let preview2 = origin
        .preview_delta(
            &delta2,
            "crm_deals",
            "deal-carol-post-expiry",
            CrdtDeltaPreviewLimits::default(),
        )
        .expect("origin preview delta2 must not fail with PreviewPendingDependencies");
    assert_eq!(
        preview2.write_set,
        vec![("crm_deals".into(), "deal-carol-post-expiry".into())]
    );
    origin.import(&delta2).expect("origin import delta2");

    assert!(origin.row_exists("crm_deals", "deal-carol-offline"));
    assert!(origin.row_exists("crm_deals", "deal-carol-post-expiry"));
    assert!(!origin.row_exists("crm_deals", "deal-acme-carol"));
    assert_eq!(
        lite.list_ids("crm_deals").len(),
        3,
        "merged local view retains all 3 rows"
    );
}

#[test]
fn shape_snapshot_before_first_sync_write_does_not_poison_first_delta() {
    let mut lite = CrdtEngine::new(42).unwrap();
    let origin = CrdtState::new(1).unwrap();

    // ShapeSnapshot arrives before any sync = true write.
    publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-acme-carol",
        &[("title", LoroValue::String("Acme".into()))],
        false,
    );
    assert!(lite.sync_state("crm_deals").is_none());

    // First sync = true write authors cleanly into fresh sync_states.
    let delta1 = publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-carol-1",
        &[("title", LoroValue::String("First".into()))],
        true,
    )
    .expect("delta1");
    origin
        .preview_delta(
            &delta1,
            "crm_deals",
            "deal-carol-1",
            CrdtDeltaPreviewLimits::default(),
        )
        .expect("origin preview delta1");
    origin.import(&delta1).expect("origin import delta1");
    assert!(origin.row_exists("crm_deals", "deal-carol-1"));
}

#[test]
fn remote_import_plus_shape_snapshot_preserves_sync_chain() {
    let mut lite = CrdtEngine::new(42).unwrap();
    let origin = CrdtState::new(1).unwrap();

    origin
        .upsert(
            "crm_deals",
            "deal-origin",
            &[("title", LoroValue::String("Origin".into()))],
        )
        .unwrap();
    let origin_delta = origin.export_snapshot().unwrap();

    // Origin ShapeDelta -> prepare_remote_import updates both sync_states and states.
    let unit = lite
        .prepare_remote_import("crm_deals", &origin_delta, crdt_memory())
        .unwrap();
    publish(&mut lite, unit);

    // ShapeSnapshot with sync = false updates only states.
    publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-snapshot",
        &[("title", LoroValue::String("Snap".into()))],
        false,
    );

    // Subsequent sync = true write on Lite must preview cleanly on Origin.
    let delta = publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-lite",
        &[("title", LoroValue::String("Lite".into()))],
        true,
    )
    .expect("delta");
    origin
        .preview_delta(
            &delta,
            "crm_deals",
            "deal-lite",
            CrdtDeltaPreviewLimits::default(),
        )
        .expect("origin preview after remote import + sync=false");
}

#[test]
fn purge_sync_true_after_shape_snapshot_succeeds_on_origin() {
    let mut lite = CrdtEngine::new(42).unwrap();
    let origin = CrdtState::new(1).unwrap();

    let delta1 = publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-1",
        &[("title", LoroValue::String("One".into()))],
        true,
    )
    .expect("delta1");
    origin.import(&delta1).unwrap();

    publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-snapshot",
        &[("title", LoroValue::String("Snap".into()))],
        false,
    );

    let purge_unit = lite
        .purge_document("crm_deals", "deal-1", true, crdt_memory())
        .unwrap();
    let purge_delta = purge_unit.pending_deltas()[0].delta_bytes.clone();
    publish(&mut lite, purge_unit);

    origin
        .preview_delta(
            &purge_delta,
            "crm_deals",
            "deal-1",
            CrdtDeltaPreviewLimits::default(),
        )
        .expect("origin preview purge delta");
}

#[test]
fn persistence_and_restore_preserve_sync_state_isolation() {
    let mut lite = CrdtEngine::new(42).unwrap();
    let origin = CrdtState::new(1).unwrap();

    // Step 1: sync = true write -> plan_prepared_persistence captures both view and sync checkpoints.
    let fields1 = [("title", LoroValue::String("One".into()))];
    let unit1 = lite
        .prepare_unit(
            "crm_deals",
            &[("deal-1", CrdtUnitWrite::Upsert(&fields1))],
            true,
            crdt_memory(),
        )
        .unwrap();
    let delta1 = unit1.pending_deltas()[0].delta_bytes.clone();
    origin.import(&delta1).unwrap();
    let commit1 = lite.plan_prepared_persistence(unit1).unwrap();
    let w1 = commit1.state_write().expect("checkpoint write");
    assert!(matches!(w1.kind, CrdtWriteKind::Checkpoint { .. }));
    let view_snap = w1.bytes.clone();
    let sync_snap = match w1.sync.as_ref().expect("sync checkpoint") {
        s if matches!(s.kind, SyncWriteKind::Checkpoint { .. }) => s.bytes.clone(),
        _ => panic!("expected sync checkpoint"),
    };
    drop(lite.publish_unit(commit1));
    assert!(lite.plan_persistence().unwrap().is_empty());

    // Step 2: sync = false ShapeSnapshot -> only view produces a delta, sync stays clean.
    let fields_snap = [("title", LoroValue::String("Snap".into()))];
    let unit_snap = lite
        .prepare_unit(
            "crm_deals",
            &[("deal-snapshot", CrdtUnitWrite::Upsert(&fields_snap))],
            false,
            crdt_memory(),
        )
        .unwrap();
    let commit2 = lite.plan_prepared_persistence(unit_snap).unwrap();
    let w2 = commit2.state_write().expect("view delta write");
    assert!(matches!(w2.kind, CrdtWriteKind::Delta { .. }));
    assert!(w2.sync.is_none());
    let view_delta = w2.bytes.clone();
    drop(lite.publish_unit(commit2));
    assert!(lite.plan_persistence().unwrap().is_empty());

    // Simulate restart by restoring view and sync states separately.
    let mut reopened = CrdtEngine::new(42).unwrap();
    reopened
        .import_view_snapshot("crm_deals", &view_snap)
        .unwrap();
    reopened
        .import_view_local_tracked("crm_deals", &view_delta)
        .unwrap();
    reopened
        .import_sync_snapshot("crm_deals", &sync_snap)
        .unwrap();

    assert!(reopened.exists("crm_deals", "deal-1"));
    assert!(reopened.exists("crm_deals", "deal-snapshot"));

    // Author doc #2 after restart -> Origin preview MUST succeed.
    let delta2 = publish_sync_write(
        &mut reopened,
        "crm_deals",
        "deal-2",
        &[("title", LoroValue::String("Two".into()))],
        true,
    )
    .expect("delta2");
    origin
        .preview_delta(
            &delta2,
            "crm_deals",
            "deal-2",
            CrdtDeltaPreviewLimits::default(),
        )
        .expect("origin preview delta2 after restart");
}

#[test]
fn prepare_reject_rollback_does_not_mutate_sync_state() {
    let mut lite = CrdtEngine::new(42).unwrap();
    publish_sync_write(
        &mut lite,
        "crm_deals",
        "deal-1",
        &[("title", LoroValue::String("One".into()))],
        true,
    );
    let mid = lite.pending_deltas()[0].mutation_id;
    let before_frontiers = lite
        .sync_state("crm_deals")
        .unwrap()
        .with_state(|s| s.frontier());

    let unit = lite
        .prepare_reject_rollback(mid, crdt_memory())
        .unwrap()
        .unwrap();
    publish(&mut lite, unit);
    lite.drop_pending(mid);

    let after_frontiers = lite
        .sync_state("crm_deals")
        .unwrap()
        .with_state(|s| s.frontier());
    assert_eq!(before_frontiers, after_frontiers);
    assert!(!lite.exists("crm_deals", "deal-1"));
}

#[test]
fn remote_row_no_echo_preserves_local_edits_without_frontier_gap() {
    let mut lite = CrdtEngine::new(42).unwrap();

    // Deliver three unrelated rows and the target row into `states` only.
    for (id, title, note) in [
        ("other1", "v0", "n0"),
        ("other2", "v0", "n0"),
        ("other3", "v0", "n0"),
        ("x", "v1", "n1"),
    ] {
        let unit = lite
            .prepare_unit(
                "c",
                &[(
                    id,
                    CrdtUnitWrite::Upsert(&[
                        ("id", LoroValue::String(id.into())),
                        ("title", LoroValue::String(title.into())),
                        ("note", LoroValue::String(note.into())),
                    ]),
                )],
                false,
                crdt_memory(),
            )
            .unwrap();
        assert!(unit.pending_deltas().is_empty());
        assert!(!unit.sync_enabled());
        publish(&mut lite, unit);
    }
    assert!(lite.pending_deltas().is_empty());

    // An unrelated local row must produce a self-contained delta with no gap.
    let origin = loro::LoroDoc::new();
    let delta_y = publish_sync_write_with(
        &mut lite,
        "c",
        "y",
        CrdtUnitWrite::Upsert(&[("note", LoroValue::String("local".into()))]),
    );
    assert!(
        origin.import(&delta_y).unwrap().pending.is_none(),
        "delta for unrelated row y must not depend on unsent remote rows"
    );

    // Local partial update must preserve `title` and apply `note = "n2"`.
    let delta_x = publish_sync_write_with(
        &mut lite,
        "c",
        "x",
        CrdtUnitWrite::SetFields(&[("note", LoroValue::String("n2".into()))]),
    );
    assert!(
        origin.import(&delta_x).unwrap().pending.is_none(),
        "delta for x must not depend on unsent remote rows"
    );
    let LoroValue::Map(map) = lite.read_document("c", "x").unwrap() else {
        panic!("expected map row");
    };
    assert_eq!(map.get("title"), Some(&LoroValue::String("v1".into())));
    assert_eq!(map.get("note"), Some(&LoroValue::String("n2".into())));

    // Local delete must remove the synced row without leaving a gap.
    let del_unit = lite
        .prepare_unit("c", &[("x", CrdtUnitWrite::Delete)], true, crdt_memory())
        .unwrap();
    assert_eq!(del_unit.pending_deltas().len(), 1);
    let del_delta = del_unit.pending_deltas()[0].delta_bytes.clone();
    publish(&mut lite, del_unit);
    assert!(origin.import(&del_delta).unwrap().pending.is_none());
    assert!(!lite.exists("c", "x"));
}

fn publish_sync_write_with(
    engine: &mut CrdtEngine,
    collection: &str,
    doc_id: &str,
    write: CrdtUnitWrite<'_>,
) -> Vec<u8> {
    let unit = engine
        .prepare_unit(collection, &[(doc_id, write)], true, crdt_memory())
        .expect("prepare_unit");
    let delta = unit.pending_deltas()[0].delta_bytes.clone();
    publish(engine, unit);
    delta
}

#[test]
fn direct_delete_of_remote_row_clears_view_and_has_no_gap() {
    let mut lite = CrdtEngine::new(42).unwrap();

    // Deliver remote row `x` into `states` only (no prior local write in `sync_states`).
    let unit = lite
        .prepare_unit(
            "c",
            &[(
                "x",
                CrdtUnitWrite::Upsert(&[
                    ("id", LoroValue::String("x".into())),
                    ("title", LoroValue::String("v1".into())),
                ]),
            )],
            false,
            crdt_memory(),
        )
        .unwrap();
    assert!(unit.pending_deltas().is_empty());
    publish(&mut lite, unit);
    assert!(lite.exists("c", "x"));

    // Immediate delete must clear local view and emit a self-contained delta.
    let del_unit = lite
        .prepare_unit("c", &[("x", CrdtUnitWrite::Delete)], true, crdt_memory())
        .unwrap();
    assert_eq!(del_unit.pending_deltas().len(), 1);
    let del_delta = del_unit.pending_deltas()[0].delta_bytes.clone();
    publish(&mut lite, del_unit);
    assert!(!lite.exists("c", "x"));

    let origin = loro::LoroDoc::new();
    assert!(origin.import(&del_delta).unwrap().pending.is_none());
}
