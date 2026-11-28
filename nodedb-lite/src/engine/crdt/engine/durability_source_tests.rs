// SPDX-License-Identifier: Apache-2.0

//! Non-native source capture retains actual owner and revision authority.

use std::sync::{Arc, Mutex};

use loro::LoroValue;
use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use super::{CrdtEngine, bind, memory, source};
use crate::nodedb::LockExt;
use crate::storage::publish_hook::UNNUMBERED_COMMIT;

#[test]
fn source_capture_without_native_candidates_preserves_later_revisions() {
    let owner = source();
    let scope = memory();
    let (acked, resequenced) = {
        let engine = owner.lock_or_recover();
        (
            engine.pending_deltas()[0].mutation_id,
            engine.pending_deltas()[1].mutation_id,
        )
    };
    let (guard, durability) =
        CrdtEngine::lock_source_durability(&owner, &[], Some(&scope)).unwrap();
    let durability = durability.unwrap();
    assert_eq!(durability.prerequisite_collections(), ["pages"]);
    assert_eq!(durability.serialized_pending().len(), 2);
    drop(guard);

    let new_id = {
        let mut engine = owner.lock_or_recover();
        engine.acknowledge(acked);
        engine.set_pending_delta_seq(resequenced, 88);
        engine.set_acked_version("pages", 123);
        engine
            .upsert("pages", "a", &[("title", LoroValue::from("later"))])
            .unwrap()
    };
    durability.expose(UNNUMBERED_COMMIT).handle();

    let engine = owner.lock_or_recover();
    assert_eq!(engine.acked_version("pages"), 123);
    assert!(engine.pending_retirements().any(|(id, _)| id == acked));
    let dirty: Vec<_> = engine
        .pending_deltas_needing_write()
        .map(|(delta, _)| (delta.mutation_id, delta.seq))
        .collect();
    assert!(dirty.contains(&(resequenced, 88)));
    assert!(dirty.iter().any(|(id, _)| *id == new_id));
    assert_eq!(engine.plan_persistence().unwrap().len(), 1);
    assert_eq!(
        engine.read_field("pages", "a", "title"),
        Some(LoroValue::from("later")),
    );
}

#[test]
fn source_capture_rejects_a_bound_candidate_from_another_owner() {
    let owner = source();
    let other = Arc::new(Mutex::new(CrdtEngine::new(7).unwrap()));
    let scope = memory();
    let commit = {
        let mut engine = owner.lock_or_recover();
        let unit = engine
            .prepare_unit("pages", &[], true, scope.clone())
            .unwrap();
        engine.plan_prepared_persistence(unit).unwrap()
    };
    let bound = bind(&owner, commit);
    assert!(matches!(
        CrdtEngine::lock_source_durability(&other, std::slice::from_ref(&bound), Some(&scope)),
        Err(crate::error::LiteError::BadRequest { .. }),
    ));
    assert!(
        other
            .lock_or_recover()
            .read_document("pages", "a")
            .is_none()
    );
    assert_eq!(
        owner.lock_or_recover().read_field("pages", "a", "title"),
        Some(LoroValue::from("old")),
    );
}

#[test]
fn source_capture_checks_native_candidate_memory_scope() {
    let owner = source();
    let scope = memory();
    let commit = {
        let mut engine = owner.lock_or_recover();
        let unit = engine
            .prepare_unit("pages", &[], true, scope.clone())
            .unwrap();
        engine.plan_prepared_persistence(unit).unwrap()
    };
    let bound = bind(&owner, commit);
    assert!(matches!(
        CrdtEngine::lock_source_durability(&owner, std::slice::from_ref(&bound), Some(&memory()),),
        Err(crate::error::LiteError::BadRequest { .. }),
    ));
    let (guard, captured) =
        CrdtEngine::lock_source_durability(&owner, std::slice::from_ref(&bound), Some(&scope))
            .unwrap();
    assert!(captured.is_some());
    drop(guard);
}

#[test]
fn source_capture_without_native_candidates_requires_crdt_memory() {
    let owner = source();
    let scope = memory();
    let wrong_scope = ScopedMemory::new(
        Arc::clone(scope.governor()),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Vector,
    );
    assert!(matches!(
        CrdtEngine::lock_source_durability(&owner, &[], Some(&wrong_scope)),
        Err(crate::error::LiteError::BadRequest { .. }),
    ));
}
