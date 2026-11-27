// SPDX-License-Identifier: BUSL-1.1

//! Prepared native collection behavior.

use std::sync::Arc;

use loro::{Container, ContainerTrait, LoroDoc, LoroValue, ValueOrContainer};
use nodedb_crdt::CrdtState;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use super::super::row_write::CrdtUnitWrite;
use super::CrdtEngine;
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

fn source() -> CrdtEngine {
    let mut engine = CrdtEngine::new(7).unwrap();
    engine
        .upsert("pages", "a", &[("title", "old".into())])
        .unwrap();
    engine
        .list_insert(
            "pages",
            "a",
            "blocks",
            0,
            &std::collections::HashMap::from([(
                "text".to_string(),
                nodedb_types::Value::String("first".into()),
            )]),
        )
        .unwrap();
    engine
}

fn row_identity(engine: &CrdtEngine) -> loro::ContainerID {
    let doc = LoroDoc::new();
    doc.import(&engine.export_snapshot("pages").unwrap())
        .unwrap();
    let Some(ValueOrContainer::Container(Container::Map(row))) = doc.get_map("pages").get("a")
    else {
        panic!("row map missing");
    };
    row.id()
}

#[test]
fn discarding_delete_preserves_parent_children_and_delayed_remote_edits() {
    let mut engine = source();
    let before = engine.read("pages", "a");
    let parent = row_identity(&engine);
    let frontier = engine.state("pages").unwrap().oplog_version_vector();
    let pending = engine.pending_count();
    let delayed = CrdtState::new(17).unwrap();
    delayed
        .import_local(&engine.export_snapshot("pages").unwrap())
        .unwrap();
    let remote_before = delayed.oplog_version_vector();
    delayed
        .list_insert_fields(
            "pages",
            "a",
            "blocks",
            1,
            &[("text".into(), "delayed".into())],
        )
        .unwrap();
    let delta = delayed.export_updates_since(&remote_before).unwrap();

    let unit = engine
        .prepare_unit("pages", &[("a", CrdtUnitWrite::Delete)], true, memory())
        .unwrap();
    assert!(unit.read_deep("a").is_none());
    assert_eq!(engine.read("pages", "a"), before);
    assert_eq!(engine.pending_count(), pending);
    drop(unit);

    assert_eq!(row_identity(&engine), parent);
    assert_eq!(engine.read("pages", "a"), before);
    assert_eq!(
        engine.state("pages").unwrap().oplog_version_vector(),
        frontier
    );
    engine.import_remote("pages", &delta).unwrap();
    assert_eq!(
        engine.read_document("pages", "a"),
        delayed.read_row_deep("pages", "a")
    );
    assert_eq!(row_identity(&engine), parent);
}

#[test]
fn repeated_groups_export_native_row_ranges_and_publish_together() {
    let mut engine = source();
    let replay = CrdtState::new(19).unwrap();
    replay
        .import_local(&engine.export_snapshot("pages").unwrap())
        .unwrap();
    let first = [("title", LoroValue::from("prepared"))];
    let second = [("count", LoroValue::I64(3))];
    let mut unit = engine
        .prepare_unit(
            "pages",
            &[("a", CrdtUnitWrite::SetFields(&first))],
            true,
            memory(),
        )
        .unwrap();
    engine
        .extend_prepared_unit(
            &mut unit,
            &[
                ("b", CrdtUnitWrite::Upsert(&second)),
                ("a", CrdtUnitWrite::SetFields(&second)),
            ],
        )
        .unwrap();
    assert_eq!(
        unit.pending_deltas()
            .iter()
            .map(|delta| delta.document_id.as_str())
            .collect::<Vec<_>>(),
        ["a", "b", "a"]
    );
    for delta in unit.pending_deltas() {
        replay.import(&delta.delta_bytes).unwrap();
    }
    assert_eq!(
        unit.read_deep("a"),
        replay.read_row_deep("pages", "a").as_ref()
    );
    assert_eq!(
        unit.read_deep("b"),
        replay.read_row_deep("pages", "b").as_ref()
    );
    assert!(!engine.exists("pages", "b"));
    let commit = engine.plan_prepared_persistence(unit).unwrap();
    drop(engine.publish_unit(commit));
    assert_eq!(
        engine.read_document("pages", "a"),
        replay.read_row_deep("pages", "a")
    );
    assert_eq!(
        engine.read_document("pages", "b"),
        replay.read_row_deep("pages", "b")
    );
    assert!(engine.plan_persistence().unwrap().is_empty());
}

#[test]
fn prepared_content_excludes_raw_mutations_and_releases_on_drop() {
    let mut engine = source();
    let rejected = engine.pending_deltas()[0].mutation_id;
    let unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();
    assert!(matches!(
        engine.delete("pages", "a"),
        Err(LiteError::Backpressure { .. })
    ));
    assert!(matches!(
        engine.prepare_remote_import("pages", &[], memory()),
        Err(LiteError::Backpressure { .. })
    ));
    assert!(matches!(
        engine.forget_collection("pages"),
        Err(LiteError::Backpressure { .. })
    ));
    assert!(matches!(
        engine.compact_history(),
        Err(LiteError::Backpressure { .. })
    ));
    assert!(matches!(
        engine.rotate_peer_id(8),
        Err(LiteError::Backpressure { .. })
    ));
    assert!(matches!(
        engine.prepare_reject_rollback(rejected, memory()),
        Err(LiteError::Backpressure { .. })
    ));
    assert!(matches!(
        engine.decide_reject_with_policy(
            rejected,
            &nodedb_types::sync::compensation::CompensationHint::IntegrityViolation
        ),
        Err(LiteError::Backpressure { .. })
    ));
    engine.upsert("other", "x", &[("value", 1.into())]).unwrap();
    drop(unit);
    engine.delete("pages", "a").unwrap();
}

#[test]
fn late_receipt_cannot_replace_newer_prepared_persistence_marks() {
    let mut engine = source();
    let old_receipts: Vec<_> = engine
        .plan_persistence()
        .unwrap()
        .iter()
        .map(|write| write.persisted())
        .collect();
    let epoch = engine.state_epoch("pages");
    let fields = [("title", LoroValue::from("prepared"))];
    let unit = engine
        .prepare_unit(
            "pages",
            &[("a", CrdtUnitWrite::SetFields(&fields))],
            true,
            memory(),
        )
        .unwrap();
    let commit = engine.plan_prepared_persistence(unit).unwrap();
    drop(engine.publish_unit(commit));
    engine.mark_persisted(old_receipts);
    assert_eq!(engine.state_epoch("pages"), epoch);
    assert!(engine.plan_persistence().unwrap().is_empty());
}

#[test]
fn incomplete_extension_cannot_become_a_durable_candidate() {
    let mut engine = source();
    let mut unit = engine.prepare_unit("pages", &[], true, memory()).unwrap();
    let invalid = [("blocks", LoroValue::from("scalar"))];
    assert!(
        engine
            .extend_prepared_unit(&mut unit, &[("a", CrdtUnitWrite::SetFields(&invalid))])
            .is_err()
    );
    assert!(matches!(
        engine.plan_prepared_persistence(unit),
        Err(LiteError::BadRequest { .. })
    ));
    engine
        .set_fields("pages", "a", &[("title", "next".into())])
        .unwrap();
}

#[test]
fn fork_budget_denial_leaves_source_and_admission_unchanged() {
    let mut engine = source();
    let before = engine.read("pages", "a");
    let scoped = memory();
    let _held = scoped.reserve(64 * 1024 * 1024).unwrap();
    assert!(matches!(
        engine.prepare_unit("pages", &[("a", CrdtUnitWrite::Delete)], true, scoped),
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(engine.read("pages", "a"), before);
    engine
        .set_fields("pages", "a", &[("title", "next".into())])
        .unwrap();
}

#[test]
fn preparation_error_never_exports_partial_candidate_operations_to_the_source() {
    let mut engine = source();
    let before = engine.read("pages", "a");
    let frontier = engine.state("pages").unwrap().oplog_version_vector();
    let queued = engine.pending_count();
    let first = [("title", LoroValue::from("private"))];
    let invalid = [("blocks", LoroValue::from("scalar"))];
    assert!(
        engine
            .prepare_unit(
                "pages",
                &[
                    ("a", CrdtUnitWrite::SetFields(&first)),
                    ("a", CrdtUnitWrite::SetFields(&invalid)),
                ],
                true,
                memory(),
            )
            .is_err()
    );
    assert_eq!(engine.read("pages", "a"), before);
    assert_eq!(engine.pending_count(), queued);
    assert_eq!(
        engine.state("pages").unwrap().oplog_version_vector(),
        frontier
    );
    engine.delete("pages", "a").unwrap();
}
