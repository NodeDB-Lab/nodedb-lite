// SPDX-License-Identifier: BUSL-1.1

//! Publication ownership survives binding errors.

use std::sync::{Arc, Mutex};

use loro::LoroValue;
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use super::super::row_write::CrdtUnitWrite;
use super::CrdtEngine;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::publish_hook::UNNUMBERED_COMMIT;

fn memory() -> ScopedMemory {
    ScopedMemory::new(
        Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: 1024 * 1024,
                engine_limits: EngineLimits::zeroed().with(EngineId::Crdt, 1024 * 1024),
            })
            .unwrap(),
        ),
        DatabaseId::new(0),
        TenantId::new(0),
        EngineId::Crdt,
    )
}

#[test]
fn wrong_owner_binding_preserves_both_states_and_the_other_owners_lease() {
    let owner = Arc::new(Mutex::new(CrdtEngine::new(7).unwrap()));
    let other = Arc::new(Mutex::new(CrdtEngine::new(9).unwrap()));
    let prior = [("value", LoroValue::I64(1))];
    let prepared = [("value", LoroValue::I64(2))];
    for engine in [&owner, &other] {
        engine
            .lock_or_recover()
            .upsert("docs", "a", &prior)
            .unwrap();
    }
    let unit = owner
        .lock_or_recover()
        .prepare_unit(
            "docs",
            &[("a", CrdtUnitWrite::SetFields(&prepared))],
            true,
            memory(),
        )
        .unwrap();
    let commit = owner
        .lock_or_recover()
        .plan_prepared_persistence(unit)
        .unwrap();
    let other_unit = other
        .lock_or_recover()
        .prepare_unit("docs", &[], true, memory())
        .unwrap();

    let binding = commit.bind(Arc::clone(&other));
    let Err(error) = binding else {
        panic!("cross-engine publication must reject binding before storage");
    };
    let (error, commit) = *error;
    assert!(matches!(error, LiteError::BadRequest { .. }));
    for engine in [&owner, &other] {
        let mut engine = engine.lock_or_recover();
        assert_eq!(
            engine.read_field("docs", "a", "value"),
            Some(LoroValue::I64(1))
        );
        assert!(matches!(
            engine.delete("docs", "a"),
            Err(LiteError::Backpressure { .. })
        ));
    }

    let bound = match commit.bind(Arc::clone(&owner)) {
        Ok(bound) => bound,
        Err(_) => panic!("the original owner must retain its publication capability"),
    };
    assert!(bound.state_write().is_some());
    let durability = owner
        .lock_or_recover()
        .plan_prepared_durability(std::slice::from_ref(&bound))
        .unwrap()
        .unwrap();
    assert_eq!(durability.serialized_pending().len(), 2);

    drop(bound.expose(UNNUMBERED_COMMIT));
    durability.expose(UNNUMBERED_COMMIT).handle();
    assert_eq!(
        owner.lock_or_recover().read_field("docs", "a", "value"),
        Some(LoroValue::I64(2))
    );
    assert_eq!(
        other.lock_or_recover().read_field("docs", "a", "value"),
        Some(LoroValue::I64(1))
    );
    assert!(matches!(
        other.lock_or_recover().delete("docs", "a"),
        Err(LiteError::Backpressure { .. })
    ));
    drop(other_unit);
    other.lock_or_recover().delete("docs", "a").unwrap();
}

#[test]
fn published_source_remains_excluded_until_derived_publication_releases_its_guard() {
    let owner = Arc::new(Mutex::new(CrdtEngine::new(7).unwrap()));
    let fields = [("value", LoroValue::I64(2))];
    let unit = owner
        .lock_or_recover()
        .prepare_unit(
            "docs",
            &[("a", CrdtUnitWrite::Upsert(&fields))],
            true,
            memory(),
        )
        .unwrap();
    let commit = owner
        .lock_or_recover()
        .plan_prepared_persistence(unit)
        .unwrap();
    let bound = match commit.bind(Arc::clone(&owner)) {
        Ok(bound) => bound,
        Err(_) => panic!("the original owner must bind its candidate"),
    };
    let publication = bound.expose(UNNUMBERED_COMMIT).0;
    let next = [("value", LoroValue::I64(3))];
    {
        let mut engine = owner.lock_or_recover();
        assert_eq!(
            engine.read_field("docs", "a", "value"),
            Some(LoroValue::I64(2))
        );
        assert!(matches!(
            engine.upsert("docs", "a", &next),
            Err(LiteError::Backpressure { .. })
        ));
    }
    // Derived publication and finalizers retain the guard until they finish.
    drop(publication);
    owner.lock_or_recover().upsert("docs", "a", &next).unwrap();
    assert_eq!(
        owner.lock_or_recover().read_field("docs", "a", "value"),
        Some(LoroValue::I64(3))
    );
}
