//! Write to a bare `CrdtEngine` through the prepared-unit API.
//!
//! A prepared unit forks the engine's collection and never modifies the
//! engine. Each helper here prepares a unit, then imports the unit's update
//! into the engine so the next write continues the same operation history,
//! as a published unit does.

use std::sync::Arc;

use loro::LoroValue;
use nodedb_lite::engine::crdt::CrdtEngine;
use nodedb_lite::engine::crdt::engine::{CrdtUnitWrite, PendingDelta};
use nodedb_mem::{EngineId, EngineLimits, GovernorConfig, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

/// CRDT-scoped memory with a budget far above any test write.
pub fn crdt_memory() -> ScopedMemory {
    let per_engine = 64 << 20;
    let governor = MemoryGovernor::new(GovernorConfig {
        global_ceiling: per_engine * EngineId::ALL.len(),
        engine_limits: EngineLimits::uniform(per_engine),
    })
    .expect("memory governor");
    ScopedMemory::new(
        Arc::new(governor),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Crdt,
    )
}

/// Upsert row `id` of `collection` and return the one outbound delta it stages.
pub fn upsert_delta(
    engine: &mut CrdtEngine,
    collection: &str,
    id: &str,
    fields: &[(&str, LoroValue)],
) -> PendingDelta {
    let unit = engine
        .prepare_unit(
            collection,
            &[(id, CrdtUnitWrite::Upsert(fields))],
            true,
            crdt_memory(),
        )
        .expect("prepare unit");
    let delta = unit
        .pending_deltas()
        .first()
        .cloned()
        .expect("prepared unit stages a delta");
    drop(unit);
    engine
        .import_local_tracked(collection, &delta.delta_bytes)
        .expect("apply staged delta to the engine");
    delta
}

/// Upsert row `id` of `collection`, apply it to the engine, and queue its
/// delta as the engine's only pending delta. Returns the delta's mutation id.
pub fn queue_upsert(
    engine: &mut CrdtEngine,
    collection: &str,
    id: &str,
    fields: &[(&str, LoroValue)],
) -> u64 {
    let delta = upsert_delta(engine, collection, id, fields);
    let encoded = CrdtEngine::serialize_delta(&delta).expect("encode pending delta");
    engine
        .restore_pending_deltas_incremental(
            &[(CrdtEngine::delta_storage_key(delta.mutation_id), encoded)],
            false,
        )
        .expect("queue pending delta");
    delta.mutation_id
}

/// Import remote update `data` into `collection` of `engine`, as a published
/// remote import does. Returns the ids of the rows the update wrote.
///
/// The prepared import admits `data` with the size ceilings of a remote
/// update. The admitted update then applies to the engine.
pub fn import_remote(engine: &mut CrdtEngine, collection: &str, data: &[u8]) -> Vec<String> {
    let unit = engine
        .prepare_remote_import(collection, data, crdt_memory())
        .expect("prepare remote import");
    let changed = unit.changed_ids().map(str::to_owned).collect();
    drop(unit);
    engine
        .import_local_tracked(collection, data)
        .expect("apply admitted import to the engine");
    changed
}
