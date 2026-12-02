// SPDX-License-Identifier: BUSL-1.1

//! Shared source durability captures current outbox facts once.

use std::sync::{Arc, Mutex};

use loro::LoroValue;
use nodedb_crdt::CrdtState;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use super::super::bound::BoundPreparedCrdtCommit;
use super::super::prepared_persist::PreparedCrdtCommit;
use super::super::row_write::CrdtUnitWrite;
use super::super::types::PendingDelta;
use super::CrdtEngine;
use crate::nodedb::LockExt;
use crate::storage::publish_hook::UNNUMBERED_COMMIT;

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

fn source() -> Arc<Mutex<CrdtEngine>> {
    let owner = Arc::new(Mutex::new(CrdtEngine::new(7).unwrap()));
    {
        let mut engine = owner.lock_or_recover();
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
    }
    owner
}

fn bind(owner: &Arc<Mutex<CrdtEngine>>, commit: PreparedCrdtCommit) -> BoundPreparedCrdtCommit {
    match commit.bind(Arc::clone(owner)) {
        Ok(bound) => bound,
        Err(_) => panic!("the original engine must bind its candidate"),
    }
}

#[test]
fn publication_preserves_live_ack_resequence_and_dirty_revisions() {
    let owner = source();
    let (acked, resequenced, new_id, commit) = {
        let mut engine = owner.lock_or_recover();
        let acked = engine.pending_deltas()[0].mutation_id;
        let resequenced = engine.pending_deltas()[1].mutation_id;
        let fields = [("title", LoroValue::from("prepared"))];
        let unit = engine
            .prepare_unit(
                "pages",
                &[("a", CrdtUnitWrite::SetFields(&fields))],
                true,
                memory(),
            )
            .unwrap();
        let new_id = unit.pending_deltas()[0].mutation_id;
        (
            acked,
            resequenced,
            new_id,
            engine.plan_prepared_persistence(unit).unwrap(),
        )
    };
    let bound = bind(&owner, commit);
    let durability = owner
        .lock_or_recover()
        .plan_prepared_durability(std::slice::from_ref(&bound))
        .unwrap()
        .unwrap();
    {
        let mut engine = owner.lock_or_recover();
        engine.acknowledge(acked);
        engine.set_pending_delta_seq(resequenced, 42);
        engine.set_acked_version("pages", 91);
    }
    let publication = bound.expose(UNNUMBERED_COMMIT).0;
    durability.expose(UNNUMBERED_COMMIT).handle();
    drop(publication);
    let engine = owner.lock_or_recover();
    assert_eq!(engine.acked_version("pages"), 91);
    assert!(engine.pending_retirements().any(|(id, _)| id == acked));
    assert!(
        !engine
            .pending_deltas()
            .iter()
            .any(|delta| delta.mutation_id == acked)
    );
    assert_eq!(
        engine
            .pending_deltas()
            .iter()
            .find(|delta| delta.mutation_id == resequenced)
            .unwrap()
            .seq,
        42
    );
    assert!(
        engine
            .pending_deltas()
            .iter()
            .any(|delta| delta.mutation_id == new_id)
    );
    assert_eq!(
        engine
            .pending_deltas_needing_write()
            .map(|(delta, _)| delta.mutation_id)
            .collect::<Vec<_>>(),
        [resequenced]
    );
}

#[test]
fn local_only_candidate_persists_without_outbound_publication() {
    let owner = source();
    let (count, commit) = {
        let mut engine = owner.lock_or_recover();
        let count = engine.pending_count();
        let fields = [("title", LoroValue::from("local"))];
        let unit = engine
            .prepare_unit(
                "pages",
                &[("a", CrdtUnitWrite::SetFields(&fields))],
                false,
                memory(),
            )
            .unwrap();
        assert!(unit.pending_deltas().is_empty());
        (count, engine.plan_prepared_persistence(unit).unwrap())
    };
    let bound = bind(&owner, commit);
    assert!(bound.state_write().is_some());
    let durability = owner
        .lock_or_recover()
        .plan_prepared_durability(std::slice::from_ref(&bound))
        .unwrap()
        .unwrap();
    assert_eq!(durability.serialized_pending().len(), count);
    let publication = bound.expose(UNNUMBERED_COMMIT).0;
    durability.expose(UNNUMBERED_COMMIT).handle();
    drop(publication);
    let engine = owner.lock_or_recover();
    assert_eq!(engine.pending_count(), count);
    assert_eq!(
        engine.read_field("pages", "a", "title"),
        Some("local".into())
    );
    assert!(engine.plan_persistence().unwrap().is_empty());
    assert!(!engine.has_unpersisted_deltas());
}

#[test]
fn prepared_persistence_captures_unpersisted_prerequisites_for_replay() {
    let owner = Arc::new(Mutex::new(CrdtEngine::new(7).unwrap()));
    let commit = {
        let mut engine = owner.lock_or_recover();
        engine
            .upsert("docs", "a", &[("first", LoroValue::I64(1))])
            .unwrap();
        let fields = [("second", LoroValue::I64(2))];
        let unit = engine
            .prepare_unit(
                "docs",
                &[("a", CrdtUnitWrite::SetFields(&fields))],
                true,
                memory(),
            )
            .unwrap();
        engine.plan_prepared_persistence(unit).unwrap()
    };
    let expected = commit.unit().read_deep("a").cloned();
    let bound = bind(&owner, commit);
    let durability = owner
        .lock_or_recover()
        .plan_prepared_durability(std::slice::from_ref(&bound))
        .unwrap()
        .unwrap();
    let receiver = CrdtState::new(19).unwrap();
    assert_eq!(durability.serialized_pending().len(), 2);
    for (_, bytes) in durability.serialized_pending() {
        let delta: PendingDelta = zerompk::from_msgpack(bytes).unwrap();
        receiver.import(&delta.delta_bytes).unwrap();
    }
    assert_eq!(receiver.read_row_deep("docs", "a"), expected);
    let publication = bound.expose(UNNUMBERED_COMMIT).0;
    durability.expose(UNNUMBERED_COMMIT).handle();
    drop(publication);
    assert_eq!(
        owner.lock_or_recover().read_document("docs", "a"),
        receiver.read_row_deep("docs", "a")
    );
}

#[test]
fn final_shared_snapshot_excludes_early_acks_and_captures_new_sequences_and_candidate_overrides() {
    let owner = source();
    let (acked, resequenced, commits) = {
        let mut engine = owner.lock_or_recover();
        let acked = engine.pending_deltas()[0].mutation_id;
        let resequenced = engine.pending_deltas()[1].mutation_id;
        engine
            .upsert("other", "o", &[("v", LoroValue::I64(3))])
            .unwrap();
        let fields = [("v", LoroValue::I64(4))];
        let first = engine
            .prepare_unit(
                "pages",
                &[("a", CrdtUnitWrite::SetFields(&fields))],
                true,
                memory(),
            )
            .unwrap();
        let second = engine
            .prepare_unit(
                "second",
                &[("b", CrdtUnitWrite::Upsert(&fields))],
                true,
                memory(),
            )
            .unwrap();
        let commits = vec![
            engine.plan_prepared_persistence(first).unwrap(),
            engine.plan_prepared_persistence(second).unwrap(),
        ];
        (acked, resequenced, commits)
    };
    let units: Vec<_> = commits
        .into_iter()
        .map(|commit| bind(&owner, commit))
        .collect();
    let durability = {
        let mut engine = owner.lock_or_recover();
        engine.acknowledge(acked);
        engine.set_pending_delta_seq(resequenced, 77);
        engine.plan_prepared_durability(&units).unwrap().unwrap()
    };
    assert_eq!(durability.prerequisite_collections(), ["other"]);
    assert_eq!(durability.state_writes().len(), 1);
    assert_eq!(durability.state_writes()[0].collection, "other");
    assert!(
        durability
            .retired_pending_keys()
            .contains(&CrdtEngine::delta_storage_key(acked))
    );
    let persisted: Vec<PendingDelta> = durability
        .serialized_pending()
        .iter()
        .map(|(_, bytes)| zerompk::from_msgpack(bytes).unwrap())
        .collect();
    assert_eq!(persisted.len(), 4);
    assert_eq!(
        persisted
            .iter()
            .find(|delta| delta.mutation_id == resequenced)
            .unwrap()
            .seq,
        77
    );
    assert_eq!(
        durability.max_mutation_id(),
        persisted
            .iter()
            .map(|delta| delta.mutation_id)
            .max()
            .unwrap()
    );
    let publications: Vec<_> = units
        .into_iter()
        .map(|unit| unit.expose(UNNUMBERED_COMMIT).0)
        .collect();
    durability.expose(UNNUMBERED_COMMIT).handle();
    drop(publications);
    let engine = owner.lock_or_recover();
    assert!(!engine.has_unpersisted_deltas());
    assert!(engine.plan_persistence().unwrap().is_empty());
}

#[test]
fn clean_backlog_payloads_do_not_consume_the_next_source_statements_capture_budget() {
    let owner = Arc::new(Mutex::new(CrdtEngine::new(7).unwrap()));
    let clean_max = {
        let mut engine = owner.lock_or_recover();
        let mut random = 17u64;
        for row in 0..4 {
            let bytes: Vec<u8> = (0..256 * 1024)
                .map(|_| {
                    random ^= random << 13;
                    random ^= random >> 7;
                    random ^= random << 17;
                    random as u8
                })
                .collect();
            engine
                .upsert(
                    "backlog",
                    &row.to_string(),
                    &[("body", LoroValue::Binary(bytes.into()))],
                )
                .unwrap();
        }
        let receipts: Vec<_> = engine
            .plan_persistence()
            .unwrap()
            .iter()
            .map(|write| write.persisted())
            .collect();
        engine.mark_persisted(receipts);
        let dirty: Vec<_> = engine
            .pending_deltas_needing_write()
            .map(|(delta, revision)| (delta.mutation_id, revision))
            .collect();
        engine.mark_pending_deltas_persisted(dirty);
        assert!(
            engine
                .pending_deltas()
                .iter()
                .map(|delta| delta.delta_bytes.len())
                .sum::<usize>()
                > 256 * 1024
        );
        engine.pending_max_mutation_id()
    };
    for sync in [false, true] {
        let memory = ScopedMemory::new(
            Arc::new(
                MemoryGovernor::new(GovernorConfig {
                    global_ceiling: 8192,
                    engine_limits: EngineLimits::zeroed().with(EngineId::Crdt, 8192),
                })
                .unwrap(),
            ),
            DatabaseId::new(0),
            TenantId::new(0),
            EngineId::Crdt,
        );
        let fields = [("v", LoroValue::I64(i64::from(sync)))];
        let commit = {
            let mut engine = owner.lock_or_recover();
            let unit = engine
                .prepare_unit(
                    "local",
                    &[("a", CrdtUnitWrite::SetFields(&fields))],
                    sync,
                    memory.clone(),
                )
                .unwrap();
            engine.plan_prepared_persistence(unit).unwrap()
        };
        let bound = bind(&owner, commit);
        let before = memory.governor().budget(EngineId::Crdt).allocated();
        let durability = owner
            .lock_or_recover()
            .plan_prepared_durability(std::slice::from_ref(&bound))
            .unwrap()
            .unwrap();
        let captured = memory
            .governor()
            .budget(EngineId::Crdt)
            .allocated()
            .saturating_sub(before);
        assert!(captured < 4096);
        assert_eq!(durability.serialized_pending().len(), usize::from(sync));
        assert!(durability.retired_pending_keys().is_empty());
        assert!(durability.state_writes().is_empty());
        if !sync {
            assert_eq!(durability.max_mutation_id(), clean_max);
        }
        let publication = bound.expose(UNNUMBERED_COMMIT).0;
        durability.expose(UNNUMBERED_COMMIT).handle();
        drop(publication);
        assert_eq!(
            owner.lock_or_recover().pending_count(),
            4 + usize::from(sync)
        );
    }
}

#[path = "durability_source_tests.rs"]
mod source_capture;
