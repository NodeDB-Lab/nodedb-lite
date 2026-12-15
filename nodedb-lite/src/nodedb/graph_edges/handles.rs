// SPDX-License-Identifier: Apache-2.0

//! The shared state an edge unit reads and writes.
//!
//! The `NodeDbLite` graph API and the SQL edge handlers each build one over
//! the same storage, CRDT engine, CSR map and write gates. So both run the
//! same unit, and a unit on one path waits for a unit on the other.

use std::sync::{Arc, Mutex};

use nodedb_mem::{EngineId, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::graph::published::{CsrMap, CsrPublished};
use crate::engine::graph::tracker::CsrTrackerHandle;
use crate::nodedb::NodeDbLite;
use crate::storage::engine::StorageEngine;

use super::gate::EdgeWriteGates;

/// Borrowed handles to the state every edge unit shares.
pub(crate) struct EdgeUnitHandles<'h, S: StorageEngine> {
    pub admission: &'h Arc<FtsState>,
    pub permit: Option<&'h TextMutationPermit>,
    pub storage: &'h Arc<S>,
    pub crdt: &'h Arc<Mutex<CrdtEngine>>,
    pub csr: &'h CsrMap,
    pub csr_published: &'h Arc<Mutex<Arc<CsrPublished>>>,
    pub csr_state: &'h CsrTrackerHandle,
    pub engine: &'h crate::query::engine::LiteQueryEngine<S>,
    pub gates: &'h EdgeWriteGates,
    pub governor: &'h Arc<MemoryGovernor>,
}

impl<S: StorageEngine> Clone for EdgeUnitHandles<'_, S> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<S: StorageEngine> Copy for EdgeUnitHandles<'_, S> {}

impl<S: StorageEngine> EdgeUnitHandles<'_, S> {
    /// Native candidates charge CRDT-scoped memory.
    pub(super) fn crdt_memory(&self) -> ScopedMemory {
        ScopedMemory::new(
            Arc::clone(self.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Crdt,
        )
    }

    /// New CSR indexes and staged edge identifiers charge graph-scoped memory.
    pub(super) fn graph_memory(&self) -> ScopedMemory {
        ScopedMemory::new(
            Arc::clone(self.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Graph,
        )
    }
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// The edge unit handles of this database. The SQL edge handlers of its
    /// query engine build the same handles.
    pub(crate) fn edge_unit_handles(&self) -> EdgeUnitHandles<'_, S> {
        EdgeUnitHandles {
            admission: &self.fts_state,
            permit: None,
            storage: &self.storage,
            crdt: &self.crdt,
            csr: &self.csr,
            csr_published: &self.csr_published,
            csr_state: &self.csr_state,
            engine: &self.query_engine,
            gates: &self.query_engine.edge_write_gates,
            governor: &self.governor,
        }
    }
}
