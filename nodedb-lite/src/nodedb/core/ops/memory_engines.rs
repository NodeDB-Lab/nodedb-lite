// SPDX-License-Identifier: Apache-2.0

//! Memory governor reporting and per-engine handle accessors.

use std::sync::{Arc, Mutex};

use nodedb_mem::{EngineId, MemoryGovernor, PressureLevel, ReservationToken, ScopedMemory};
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::{DatabaseId, TenantId};

use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::nodedb::core::types::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

const DOC_PUT_ENGINES: &[EngineId] = &[EngineId::Crdt, EngineId::DocumentSchemaless];
const DOC_PUT_VECTOR_ENGINES: &[EngineId] = &[
    EngineId::Crdt,
    EngineId::DocumentSchemaless,
    EngineId::Vector,
];

/// Reject writes when the global memory ceiling or any specified engine is at
/// [`PressureLevel::Emergency`].
pub(crate) fn check_write_pressure(
    governor: &MemoryGovernor,
    engines: &[EngineId],
    op: &str,
) -> Result<(), LiteError> {
    if governor.global_pressure() == PressureLevel::Emergency {
        return Err(LiteError::Backpressure {
            detail: format!("{op} rejected: global memory governor is at Emergency pressure"),
        });
    }
    for &engine in engines {
        if governor.engine_pressure(engine) == PressureLevel::Emergency {
            return Err(LiteError::Backpressure {
                detail: format!("{op} rejected: {engine} memory budget is at Emergency pressure"),
            });
        }
    }
    Ok(())
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Reject writes when the global memory ceiling or any specified engine is at
    /// `Emergency` pressure.
    pub(crate) fn check_pressure(&self, engines: &[EngineId], op: &str) -> NodeDbResult<()> {
        check_write_pressure(&self.governor, engines, op).map_err(NodeDbError::from)
    }

    /// Reject document writes under global or document/CRDT (plus vector when attached)
    /// `Emergency` pressure.
    pub(crate) fn check_document_put_pressure(
        &self,
        with_vector: bool,
        op: &str,
    ) -> NodeDbResult<()> {
        let engines = if with_vector {
            DOC_PUT_VECTOR_ENGINES
        } else {
            DOC_PUT_ENGINES
        };
        self.check_pressure(engines, op)
    }
    /// A scope charging `engine` against Lite's single database and tenant.
    ///
    /// Lite runs one database and one tenant, so every scope it builds uses
    /// [`DatabaseId::DEFAULT`] and tenant zero.
    pub(crate) fn memory_for(&self, engine: EngineId) -> ScopedMemory {
        ScopedMemory::new(
            Arc::clone(&self.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            engine,
        )
    }

    /// Update memory governor with current engine usage.
    pub fn update_memory_stats(&self) {
        self.update_memory_stats_for(&[
            EngineId::Vector,
            EngineId::Graph,
            EngineId::Crdt,
            EngineId::Kv,
        ]);
    }

    /// Report current KV read-cache and write-buffer bytes to the memory governor.
    pub(crate) fn sync_kv_memory_charge(&self) {
        self.charge_engine_usage(
            &self.kv_mem_token,
            EngineId::Kv,
            self.kv_local.kv_memory_bytes(),
        );
    }

    /// Update memory governor for the specified `engines` in O(1) per collection.
    pub(crate) fn update_memory_stats_for(&self, engines: &[EngineId]) {
        for &engine in engines {
            match engine {
                #[cfg(feature = "vector")]
                EngineId::Vector => {
                    if let Ok(indices) = self.vector_state.hnsw_indices.lock() {
                        let prepared = self.vector_state.prepared_memory.lock_or_recover();
                        let hnsw_bytes: usize = indices
                            .iter()
                            .filter(|(key, _)| {
                                !prepared
                                    .get(*key)
                                    .is_some_and(|memory| memory.graph.is_some())
                            })
                            .map(|(_, idx)| idx.len() * (idx.dim() * 4 + 128))
                            .sum();
                        self.charge_engine_usage(
                            &self.vector_mem_token,
                            EngineId::Vector,
                            hnsw_bytes,
                        );
                    }
                }
                #[cfg(feature = "graph")]
                EngineId::Graph => {
                    if let Ok(csr_state) = self.csr_state.lock() {
                        self.charge_engine_usage(
                            &self.graph_mem_token,
                            EngineId::Graph,
                            csr_state.total_mem_bytes(),
                        );
                    }
                }
                EngineId::Crdt => {
                    if let Ok(crdt) = self.crdt.lock() {
                        self.charge_engine_usage(
                            &self.crdt_mem_token,
                            EngineId::Crdt,
                            crdt.estimated_memory_bytes(),
                        );
                    }
                }
                EngineId::Kv => {
                    self.sync_kv_memory_charge();
                }
                _ => {}
            }
        }
    }

    /// Replace `slot`'s held reservation with one charging `bytes` for `engine`.
    ///
    /// `report_usage` reports an absolute current footprint, not a delta, so
    /// the previous token drops before the new one is charged — otherwise the
    /// governor would see the sum of every report instead of the current one.
    /// Single-database, single-tenant: uses [`DatabaseId::DEFAULT`] and
    /// `TenantId::new(0)`, matching every other Lite call site.
    fn charge_engine_usage(
        &self,
        slot: &Mutex<Option<ReservationToken>>,
        engine: EngineId,
        bytes: usize,
    ) {
        let scoped = ScopedMemory::new(
            Arc::clone(&self.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            engine,
        );
        let mut token = slot.lock_or_recover();
        token.take();
        *token = Some(scoped.charge(bytes));
    }

    /// List currently loaded HNSW collections.
    pub fn loaded_collections(&self) -> NodeDbResult<Vec<String>> {
        #[cfg(feature = "vector")]
        {
            let indices = self.vector_state.hnsw_indices.lock_or_recover();
            Ok(indices
                .keys()
                .map(|key| key.collection())
                .collect::<std::collections::BTreeSet<_>>()
                .into_iter()
                .map(str::to_owned)
                .collect())
        }
        #[cfg(not(feature = "vector"))]
        {
            Ok(Vec::new())
        }
    }

    /// Access the memory governor.
    pub fn governor(&self) -> &Arc<MemoryGovernor> {
        &self.governor
    }

    /// Access the user-defined CRS catalog every expression and filter
    /// evaluation resolves against. Open loads the stored set into it.
    #[cfg(feature = "sql")]
    pub fn crs_catalog(&self) -> &Arc<crate::crs::CrsCatalog> {
        self.query_engine.crs()
    }

    /// Access the sequence registry that `nextval` / `currval` / `setval`
    /// in a SELECT list read. Register a `LiteSequenceDef` here before
    /// querying it.
    #[cfg(feature = "sql")]
    pub fn sequences(&self) -> &Arc<crate::sequence::LiteSequenceRegistry> {
        self.query_engine.sequences()
    }

    /// Access the strict document engine (for direct Binary Tuple CRUD).
    pub fn strict_engine(&self) -> &Arc<StrictEngine<S>> {
        &self.strict
    }

    /// Access the columnar analytics engine (for direct segment operations).
    #[cfg(feature = "columnar")]
    pub fn columnar_engine(&self) -> &Arc<crate::engine::columnar::ColumnarEngine<S>> {
        &self.columnar
    }

    /// Access the HTAP bridge (for materialized view inspection).
    pub fn htap_bridge(&self) -> &Arc<crate::engine::htap::HtapBridge> {
        &self.htap
    }

    /// Read a detached native Timeseries snapshot. Changes affect this copy only.
    pub fn timeseries_snapshot(
        &self,
    ) -> Result<crate::engine::timeseries::engine::TimeseriesEngine, crate::error::LiteError> {
        self.fts_state.commits.check_readable()?;
        let mut snapshot = self.timeseries.lock_or_recover().detached_snapshot()?;
        snapshot.account_restored(Arc::clone(&self.governor))?;
        Ok(snapshot)
    }
}
