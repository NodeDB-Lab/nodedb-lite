// SPDX-License-Identifier: BUSL-1.1

//! Shared fixtures for the CRDT engine's inline tests.

use super::prepared::PreparedCrdtUnit;
use super::types::CrdtEngine;

/// CRDT-scoped memory with a budget far above any test write.
pub(super) fn crdt_memory() -> nodedb_mem::ScopedMemory {
    crate::query::engine::test_scoped_memory(
        &crate::query::engine::test_governor(),
        nodedb_mem::EngineId::Crdt,
    )
}

/// Freeze `unit` and publish it to `engine`, as a durable commit does once
/// its storage batch lands.
pub(super) fn publish(engine: &mut CrdtEngine, unit: PreparedCrdtUnit) {
    let commit = engine
        .plan_prepared_persistence(unit)
        .expect("plan prepared persistence");
    drop(engine.publish_unit(commit));
}
