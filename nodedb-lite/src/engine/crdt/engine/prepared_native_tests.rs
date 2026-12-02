// SPDX-License-Identifier: BUSL-1.1

//! List edits, version restores, local imports and open-time installs in a
//! private candidate.

use std::collections::HashMap;
use std::sync::Arc;

use loro::LoroValue;
use nodedb_crdt::CrdtState;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use super::CrdtListEdit;
use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;

fn memory() -> ScopedMemory {
    ScopedMemory::new(
        Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 64 * 1024 * 1024,
                engine_limits: EngineLimits::zeroed().with(EngineId::Crdt, 64 * 1024 * 1024),
            })
            .unwrap(),
        ),
        DatabaseId::new(0),
        TenantId::new(0),
        EngineId::Crdt,
    )
}

/// A page row with one block in its `blocks` list.
fn page(engine: &mut CrdtEngine) {
    engine
        .upsert("pages", "a", &[("title", "old".into())])
        .unwrap();
    engine
        .list_insert(
            "pages",
            "a",
            "blocks",
            0,
            &HashMap::from([(
                "text".to_string(),
                nodedb_types::Value::String("first".into()),
            )]),
        )
        .unwrap();
}

fn source() -> CrdtEngine {
    let mut engine = CrdtEngine::new(7).unwrap();
    page(&mut engine);
    engine
}

/// Replay every queued delta of `engine`, then `extra`, into a fresh peer.
fn replay(engine: &CrdtEngine, extra: &[crate::engine::crdt::engine::PendingDelta]) -> CrdtState {
    let peer = CrdtState::new(CrdtEngine::collection_peer_id(99, "pages")).unwrap();
    for delta in engine.pending_deltas().iter().chain(extra) {
        peer.import(&delta.delta_bytes).unwrap();
    }
    peer
}

fn publish(engine: &mut CrdtEngine, unit: super::PreparedCrdtUnit) {
    let commit = engine.plan_prepared_persistence(unit).unwrap();
    drop(engine.publish_unit(commit));
}

#[test]
fn a_list_edit_stays_private_until_publication_and_replays_on_a_peer() {
    let mut engine = source();
    let before = engine.read_document("pages", "a");
    let queued = engine.pending_count();
    let fields = [("text".to_string(), LoroValue::from("second"))];
    let mut unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();
    for edit in [
        CrdtListEdit::Insert {
            list_path: "blocks",
            index: 1,
            fields: &fields,
        },
        CrdtListEdit::Move {
            list_path: "blocks",
            from_index: 1,
            to_index: 0,
        },
        CrdtListEdit::Delete {
            list_path: "blocks",
            index: 1,
        },
    ] {
        engine.stage_list_edit(&mut unit, "a", edit).unwrap();
    }

    assert_eq!(engine.read_document("pages", "a"), before);
    assert_eq!(engine.pending_count(), queued);
    assert_eq!(unit.pending_deltas().len(), 3);
    assert_eq!(unit.changed_ids().collect::<Vec<_>>(), ["a"]);
    let peer = replay(&engine, unit.pending_deltas());
    assert_eq!(
        peer.read_row_deep("pages", "a").as_ref(),
        unit.read_deep("a")
    );

    let image = unit.read_deep("a").cloned();
    publish(&mut engine, unit);
    assert_eq!(engine.read_document("pages", "a"), image);
    assert_eq!(engine.pending_count(), queued + 3);
}

#[test]
fn a_refused_list_edit_invalidates_the_candidate_and_leaves_the_source() {
    let mut engine = source();
    let before = engine.read_document("pages", "a");
    let frontier = engine.state("pages").unwrap().oplog_version_vector();
    let mut unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();
    let delete = CrdtListEdit::Delete {
        list_path: "blocks",
        index: 5,
    };

    let refused = engine.stage_list_edit(&mut unit, "a", delete).unwrap_err();
    assert!(
        matches!(refused, LiteError::DataException { .. }),
        "{refused:?}"
    );
    assert!(matches!(
        engine.stage_list_edit(&mut unit, "a", delete),
        Err(LiteError::BadRequest { .. })
    ));
    assert!(matches!(
        engine.plan_prepared_persistence(unit),
        Err(LiteError::BadRequest { .. })
    ));
    assert_eq!(engine.read_document("pages", "a"), before);
    assert_eq!(
        engine.state("pages").unwrap().oplog_version_vector(),
        frontier
    );
}

#[test]
fn a_restore_stages_its_delta_and_changes_the_row_only_on_publication() {
    let mut engine = source();
    let version = engine.state("pages").unwrap().oplog_version_vector();
    engine
        .set_fields("pages", "a", &[("title", "new".into())])
        .unwrap();
    let queued = engine.pending_count();
    let mut unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();

    engine
        .stage_restore_to_version(&mut unit, "a", &version)
        .unwrap();

    assert_eq!(
        engine.read_field("pages", "a", "title"),
        Some(LoroValue::from("new"))
    );
    assert_eq!(unit.pending_deltas().len(), 1);
    let peer = replay(&engine, unit.pending_deltas());
    assert_eq!(
        peer.read_field("pages", "a", "title"),
        Some(LoroValue::from("old"))
    );
    publish(&mut engine, unit);
    assert_eq!(
        engine.read_field("pages", "a", "title"),
        Some(LoroValue::from("old"))
    );
    assert_eq!(engine.pending_count(), queued + 1);
}

#[test]
fn a_restore_to_the_live_row_stages_nothing() {
    let mut engine = source();
    let version = engine.state("pages").unwrap().oplog_version_vector();
    let mut unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();
    engine
        .stage_restore_to_version(&mut unit, "a", &version)
        .unwrap();
    assert!(unit.pending_deltas().is_empty());
}

#[test]
fn local_only_refuses_a_restore_and_stages_no_list_delta() {
    let mut engine = CrdtEngine::new(7).unwrap();
    engine.set_local_only(true);
    page(&mut engine);
    let fields = [("text".to_string(), LoroValue::from("second"))];
    let mut unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();
    let insert = CrdtListEdit::Insert {
        list_path: "blocks",
        index: 1,
        fields: &fields,
    };
    engine.stage_list_edit(&mut unit, "a", insert).unwrap();
    assert!(unit.pending_deltas().is_empty());
    assert_eq!(unit.changed_ids().collect::<Vec<_>>(), ["a"]);

    let version = loro::VersionVector::default();
    assert!(matches!(
        engine.stage_restore_to_version(&mut unit, "a", &version),
        Err(LiteError::Unsupported { .. })
    ));
}

#[test]
fn a_local_import_stages_its_rows_and_queues_nothing() {
    for local_only in [false, true] {
        let mut engine = CrdtEngine::new(7).unwrap();
        engine.set_local_only(local_only);
        page(&mut engine);
        let mut writer = CrdtEngine::new(8).unwrap();
        writer
            .upsert("pages", "b", &[("title", "imported".into())])
            .unwrap();
        let snapshot = writer.export_snapshot("pages").unwrap();
        let queued = engine.pending_count();

        let unit = engine
            .prepare_local_import("pages", &snapshot, memory())
            .unwrap();

        assert_eq!(unit.changed_ids().collect::<Vec<_>>(), ["b"]);
        assert!(unit.pending_deltas().is_empty());
        assert!(!engine.exists("pages", "b"));
        publish(&mut engine, unit);
        assert_eq!(
            engine.read_field("pages", "b", "title"),
            Some(LoroValue::from("imported"))
        );
        assert_eq!(engine.pending_count(), queued);
    }
}

#[test]
fn a_failed_local_import_leaves_the_source() {
    let mut engine = source();
    let before = engine.read_document("pages", "a");
    assert!(
        engine
            .prepare_local_import("pages", b"not a loro update", memory())
            .is_err()
    );
    assert_eq!(engine.read_document("pages", "a"), before);
    engine
        .set_fields("pages", "a", &[("title", "next".into())])
        .unwrap();
}

#[test]
fn an_open_time_install_queues_the_candidate_for_the_next_flush() {
    let mut engine = source();
    let persisted: Vec<_> = engine
        .plan_persistence()
        .unwrap()
        .iter()
        .map(|write| write.persisted())
        .collect();
    engine.mark_persisted(persisted);
    assert!(engine.plan_persistence().unwrap().is_empty());
    let queued = engine.pending_count();
    let fields = [("title", LoroValue::from("moved"))];
    let unit = engine
        .prepare_unit(
            "pages",
            &[
                ("n", CrdtUnitWrite::Upsert(&fields)),
                ("a", CrdtUnitWrite::Delete),
            ],
            true,
            memory(),
        )
        .unwrap();

    engine.install_at_open(unit).unwrap();

    assert!(!engine.exists("pages", "a"));
    assert_eq!(
        engine.read_field("pages", "n", "title"),
        Some(LoroValue::from("moved"))
    );
    assert_eq!(engine.pending_count(), queued + 2);
    assert!(!engine.plan_persistence().unwrap().is_empty());
    assert_eq!(engine.list_ids("pages"), ["n"]);
}
