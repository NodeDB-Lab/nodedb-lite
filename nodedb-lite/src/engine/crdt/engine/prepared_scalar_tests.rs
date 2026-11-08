// SPDX-License-Identifier: BUSL-1.1

//! Scalar row preparation retains assignment and discard semantics.

use std::sync::Arc;

use loro::LoroValue;
use nodedb_crdt::CrdtState;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use super::super::{CrdtEngine, CrdtUnitWrite};

fn memory() -> ScopedMemory {
    ScopedMemory::new(
        Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 64 * 1024 * 1024,
                engine_limits: EngineLimits::zeroed().with(EngineId::Crdt, 64 * 1024 * 1024),
            })
            .unwrap(),
        ),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Crdt,
    )
}

#[test]
fn prepared_scalar_merge_retains_unassigned_fields_and_peer_values() {
    let mut engine = CrdtEngine::new(1).unwrap();
    engine
        .upsert(
            "docs",
            "row",
            &[("value", "before".into()), ("kept", "retained".into())],
        )
        .unwrap();
    let assigned = [("value", LoroValue::from("after"))];
    let unit = engine
        .prepare_unit(
            "docs",
            &[("row", CrdtUnitWrite::SetFields(&assigned))],
            true,
            memory(),
        )
        .unwrap();
    let Some(LoroValue::Map(fields)) = unit.read_deep("row") else {
        panic!("candidate row excludes its field map");
    };
    assert_eq!(fields.get("kept"), Some(&LoroValue::from("retained")));
    assert_eq!(fields.get("value"), Some(&LoroValue::from("after")));
    let commit = engine.plan_prepared_persistence(unit).unwrap();
    drop(engine.publish_unit(commit));
    let peer = CrdtState::new(2).unwrap();
    for delta in engine.pending_deltas() {
        peer.import(&delta.delta_bytes).unwrap();
    }
    assert_eq!(
        peer.read_row_deep("docs", "row"),
        engine.read_document("docs", "row")
    );
}

#[test]
fn discarded_scalar_upsert_and_delete_leave_authoritative_rows_unchanged() {
    let mut engine = CrdtEngine::new(1).unwrap();
    engine
        .upsert("docs", "kept", &[("value", "before".into())])
        .unwrap();
    let before = engine.read_document("docs", "kept");
    let pending = engine.pending_count();
    let assigned = [("value", LoroValue::from("after"))];
    let unit = engine
        .prepare_unit(
            "docs",
            &[
                ("fresh", CrdtUnitWrite::Upsert(&assigned)),
                ("kept", CrdtUnitWrite::Delete),
            ],
            true,
            memory(),
        )
        .unwrap();
    assert!(unit.read_deep("fresh").is_some());
    assert!(unit.read_deep("kept").is_none());
    drop(unit);
    assert!(!engine.exists("docs", "fresh"));
    assert_eq!(engine.read_document("docs", "kept"), before);
    assert_eq!(engine.pending_count(), pending);
}
