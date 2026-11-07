// SPDX-License-Identifier: Apache-2.0

//! The shared state an edge unit reads and writes.
//!
//! The `NodeDbLite` graph API and the SQL edge handlers each build one over
//! the same storage, CRDT engine, CSR map and write gates. So both run the
//! same unit, and a unit on one path waits for a unit on the other.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_mem::{EngineId, MemoryGovernor, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};

use crate::engine::crdt::CrdtEngine;
use crate::engine::graph::index::CsrIndex;
use crate::nodedb::NodeDbLite;
use crate::storage::engine::StorageEngine;

use super::gate::EdgeWriteGates;

/// Borrowed handles to the state every edge unit shares.
pub(crate) struct EdgeUnitHandles<'h, S: StorageEngine> {
    pub storage: &'h S,
    pub crdt: &'h Mutex<CrdtEngine>,
    pub csr: &'h Mutex<HashMap<String, CsrIndex>>,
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
    /// The graph memory scope a new CSR index charges.
    ///
    /// Lite runs one database and one tenant, so the scope uses
    /// [`DatabaseId::DEFAULT`] and tenant zero.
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
            storage: self.storage.as_ref(),
            crdt: self.crdt.as_ref(),
            csr: self.csr.as_ref(),
            gates: &self.query_engine.edge_write_gates,
            governor: &self.governor,
        }
    }
}
