//! Health API — structured status report for NodeDB-Lite.
//!
//! `db.health()` returns a `HealthStatus` covering:
//! - **Storage**: accessible, approximate size
//! - **Memory**: governor pressure per engine
//! - **Engines**: HNSW collection count, CSR node/edge count, CRDT doc count, text indices
//! - **Sync**: connection state, pending delta count/bytes (if sync client available)
//!
//! The response is JSON-serializable for HTTP health endpoints.

use serde::Serialize;

use nodedb_mem::{EngineId, PressureLevel};
use nodedb_types::error::NodeDbResult;

use crate::storage::engine::StorageEngine;

use super::core::NodeDbLite;
use super::lock_ext::LockExt;

/// Overall health status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum OverallStatus {
    /// All subsystems healthy.
    Healthy,
    /// Some subsystems under pressure but functional.
    Degraded,
    /// Critical issues — immediate attention needed.
    Unhealthy,
}

/// Structured health report for NodeDB-Lite.
#[derive(Debug, Serialize)]
pub struct HealthStatus {
    /// Overall status.
    pub status: OverallStatus,
    /// Storage subsystem.
    pub storage: StorageHealth,
    /// Memory governor.
    pub memory: MemoryHealth,
    /// Engine-specific health.
    pub engines: EnginesHealth,
}

/// Storage subsystem health.
#[derive(Debug, Serialize)]
pub struct StorageHealth {
    /// Whether the storage backend is accessible (can read/write).
    pub accessible: bool,
    /// Last active storage write error, cleared on the next successful write.
    pub last_write_error: Option<String>,
}

/// Memory governor health.
#[derive(Debug, Serialize)]
pub struct MemoryHealth {
    /// Total budget in bytes.
    pub budget_bytes: usize,
    /// Total used in bytes.
    pub used_bytes: usize,
    /// Usage ratio (0.0–1.0+).
    pub usage_ratio: f64,
    /// Overall pressure level.
    pub pressure: &'static str,
    /// Per-engine breakdown.
    pub engines: EngineMemoryBreakdown,
}

/// Per-engine memory breakdown.
#[derive(Debug, Serialize)]
pub struct EngineMemoryBreakdown {
    pub hnsw: EngineMemory,
    pub csr: EngineMemory,
    pub loro: EngineMemory,
    pub fts: EngineMemory,
    pub query: EngineMemory,
}

/// Single engine memory stats.
#[derive(Debug, Serialize)]
pub struct EngineMemory {
    pub budget_bytes: usize,
    pub used_bytes: usize,
    pub pressure: &'static str,
}

/// Engine-specific health summary.
#[derive(Debug, Serialize)]
pub struct EnginesHealth {
    /// Number of loaded HNSW collections.
    pub hnsw_collection_count: usize,
    /// Total vectors across all HNSW collections.
    pub hnsw_total_vectors: usize,
    /// CSR graph node count.
    pub csr_node_count: usize,
    /// CSR graph edge count.
    pub csr_edge_count: usize,
    /// Number of CRDT collections with data.
    pub crdt_collection_count: usize,
    /// Number of text-indexed collections.
    pub text_index_count: usize,
    /// Number of collections whose full-text index is suspended due to FTS memory pressure.
    pub text_suspended_count: usize,
    /// Number of collections whose full-text index lacks a committed write.
    pub text_stale_count: usize,
    /// Sorted list of collections with suspended or stale full-text indexes.
    pub fts_degraded_collections: Vec<String>,
    /// Total pending CRDT deltas awaiting sync.
    pub pending_deltas: usize,
    /// Outbound sync queues currently at or above capacity.
    pub outbound_full_queues: Vec<String>,
}

const PRIMARY_ENGINES: &[EngineId] = &[
    EngineId::Vector,
    EngineId::Graph,
    EngineId::Crdt,
    EngineId::Columnar,
    EngineId::Timeseries,
    EngineId::Spatial,
    EngineId::Kv,
    EngineId::DocumentSchemaless,
    EngineId::DocumentStrict,
    EngineId::Array,
];

fn pressure_str(p: PressureLevel) -> &'static str {
    match p {
        PressureLevel::Normal => "normal",
        PressureLevel::Warning => "warning",
        PressureLevel::Critical => "critical",
        PressureLevel::Emergency => "emergency",
    }
}

fn engine_memory(gov: &nodedb_mem::MemoryGovernor, id: EngineId) -> EngineMemory {
    let budget = gov.budget(id);
    EngineMemory {
        budget_bytes: budget.limit(),
        used_bytes: budget.allocated(),
        pressure: pressure_str(gov.engine_pressure(id)),
    }
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Borrow the underlying storage engine.
    ///
    /// Public so benchmark code can call backend-specific methods like
    /// backend-specific methods (e.g. size reporting) for compression-ratio measurement.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// Remove deleted vectors from every HNSW index, then compact the backing
    /// storage engine, reclaiming dead pages and truncating the file.
    ///
    /// The vector pass purges the ended node versions of every collection
    /// that is not bitemporal, as a flush does. It then removes each
    /// soft-deleted node no retained system-time cut reads, and persists the
    /// compacted graphs. A bitemporal collection keeps the nodes its past
    /// cuts read.
    ///
    /// The storage pass is [`StorageEngine::compact`]. For the pagedb-backed
    /// engine it drains the deferred-free list and truncates `main.db`, so it
    /// reclaims the pages the vector pass freed. For in-memory or test
    /// engines it reclaims nothing.
    ///
    /// Inside an open transaction block it fails with an invalid transaction
    /// state error: the block holds the write admission the vector pass takes.
    /// The vector pass takes that admission only when some graph holds a
    /// soft-deleted node, so a store without one never waits on a writer.
    ///
    /// A read-only database refuses with `LiteError::ReadOnly`.
    pub async fn compact(&self) -> NodeDbResult<crate::storage::engine::CompactionOutcome> {
        let removed = self.compact_vector_pass().await?;
        let garbage = self.storage.garbage_estimate().await?;
        self.fts_state
            .commits
            .snapshots
            .enforce_retained_bytes(garbage.retained_bytes);
        let mut outcome = self.storage.compact().await?;
        self.fts_state
            .commits
            .snapshots
            .record_compaction_outcome(outcome.declined_readers_pinned);
        outcome.vector_nodes_removed = u64::try_from(removed).unwrap_or(u64::MAX);
        Ok(outcome)
    }

    /// The automatic compaction pass: [`compact`](Self::compact), with the
    /// storage pass gated on real garbage.
    ///
    /// The storage pass takes the writer lock and the reader gate. It repacks
    /// the whole store whenever one page is free. Here it runs only when
    /// [`StorageEngine::garbage_estimate`] reaches the ratio in
    /// [`StorageGarbage`](crate::storage::engine::StorageGarbage). The vector
    /// pass runs whenever some graph holds a soft-deleted node, as in
    /// `compact`. The estimate is read after it, so it counts the pages that
    /// pass frees.
    ///
    /// Returns `None` when the pass reclaimed nothing: no vector node went and
    /// the storage pass did not run.
    pub(crate) async fn auto_compact_pass(
        &self,
    ) -> NodeDbResult<Option<crate::storage::engine::CompactionOutcome>> {
        let removed = self.compact_vector_pass().await?;
        let garbage = self.storage.garbage_estimate().await?;
        self.fts_state
            .commits
            .snapshots
            .enforce_retained_bytes(garbage.retained_bytes);
        let mut outcome = if garbage.warrants_auto_compaction() {
            let outcome = self.storage.compact().await?;
            self.fts_state
                .commits
                .snapshots
                .record_compaction_outcome(outcome.declined_readers_pinned);
            outcome
        } else if removed > 0 {
            crate::storage::engine::CompactionOutcome::default()
        } else {
            return Ok(None);
        };
        outcome.vector_nodes_removed = u64::try_from(removed).unwrap_or(u64::MAX);
        Ok(Some(outcome))
    }

    /// Refuse a compaction the database cannot run, then remove the
    /// soft-deleted HNSW nodes when some graph holds one.
    ///
    /// Returns the nodes removed.
    async fn compact_vector_pass(&self) -> NodeDbResult<usize> {
        #[cfg(feature = "vector")]
        {
            self.require_writable("compact")?;
            if self.fts_state.block_owner.is_caller() {
                return Err(crate::error::LiteError::from(
                    crate::error::TxnError::WriteOutsideBlock,
                )
                .into());
            }
            if !crate::engine::vector::compact::has_tombstones(&self.vector_state) {
                return Ok(0);
            }
            let permit = self.fts_state.admit_exclusive().await?;
            let removed = self.compact_vectors().await?;
            drop(permit);
            Ok(removed)
        }
        #[cfg(not(feature = "vector"))]
        {
            Ok(0)
        }
    }

    /// Remove the soft-deleted HNSW nodes no retained cut reads, and persist the compacted graphs.
    ///
    /// The caller holds the text mutation admission, which every writer takes before the vector lease.
    /// Returns the nodes removed.
    #[cfg(feature = "vector")]
    async fn compact_vectors(&self) -> NodeDbResult<usize> {
        self.purge_vector_versions().await?;
        let compaction =
            crate::engine::vector::compact::VectorCompaction::prepare(&self.vector_state).await?;
        if compaction.is_empty() {
            return Ok(compaction.removed());
        }
        let metadata = Vec::from(self.vector_metadata_ops()?);
        let removed = compaction.persist(metadata).await?;
        if removed > 0 {
            tracing::debug!(removed, "vector compaction removed deleted nodes");
        }
        Ok(removed)
    }

    /// Get a structured health report.
    ///
    /// This is a cheap, non-blocking call — reads atomic counters and lock-free state.
    /// Safe to call frequently from health check endpoints.
    pub fn health(&self) -> HealthStatus {
        // Refresh memory stats before reporting.
        self.update_memory_stats();

        let gov = &self.governor;

        let memory = MemoryHealth {
            budget_bytes: gov.global_ceiling(),
            used_bytes: gov.total_allocated(),
            usage_ratio: gov.global_utilization_percent() as f64 / 100.0,
            pressure: pressure_str(gov.global_pressure()),
            engines: EngineMemoryBreakdown {
                hnsw: engine_memory(gov, EngineId::Vector),
                csr: engine_memory(gov, EngineId::Graph),
                loro: engine_memory(gov, EngineId::Crdt),
                fts: engine_memory(gov, EngineId::Fts),
                query: engine_memory(gov, EngineId::Query),
            },
        };

        #[cfg(feature = "vector")]
        let (hnsw_count, hnsw_vectors) = {
            let indices = self.vector_state.hnsw_indices.lock_or_recover();
            let count = indices.len();
            let vectors: usize = indices.values().map(|idx| idx.len()).sum();
            (count, vectors)
        };
        #[cfg(not(feature = "vector"))]
        let (hnsw_count, hnsw_vectors) = (0usize, 0usize);

        #[cfg(feature = "graph")]
        let (csr_nodes, csr_edges) = {
            let csr_map = self.csr.lock_or_recover();
            let nodes: usize = csr_map.values().map(|c| c.node_count()).sum();
            let edges: usize = csr_map.values().map(|c| c.edge_count()).sum();
            (nodes, edges)
        };
        #[cfg(not(feature = "graph"))]
        let (csr_nodes, csr_edges) = (0usize, 0usize);

        let (crdt_collections, pending_deltas) = {
            let crdt = self.crdt.lock_or_recover();
            (crdt.collection_names().len(), crdt.pending_count())
        };

        #[cfg(feature = "fts")]
        let (text_count, text_suspended_count, text_stale_count, fts_degraded_collections) = {
            let fts = self.fts_state.manager.lock_or_recover();
            let suspended = fts.suspended_collections();
            let stale = fts.stale_collections();
            let degraded: std::collections::BTreeSet<String> = suspended
                .iter()
                .cloned()
                .chain(stale.iter().cloned())
                .collect();
            (
                fts.collection_count(),
                suspended.len(),
                stale.len(),
                degraded.into_iter().collect(),
            )
        };
        #[cfg(not(feature = "fts"))]
        let (text_count, text_suspended_count, text_stale_count, fts_degraded_collections): (
            usize,
            usize,
            usize,
            Vec<String>,
        ) = (0, 0, 0, Vec::new());

        let mut outbound_full_queues = Vec::new();
        #[cfg(not(target_arch = "wasm32"))]
        {
            if self.columnar_outbound.as_ref().is_some_and(|q| q.is_full()) {
                outbound_full_queues.push("columnar".to_owned());
            }
            if self.vector_outbound.as_ref().is_some_and(|q| q.is_full()) {
                outbound_full_queues.push("vector".to_owned());
            }
            if self.fts_outbound.as_ref().is_some_and(|q| q.is_full()) {
                outbound_full_queues.push("fts".to_owned());
            }
            if self.spatial_outbound.as_ref().is_some_and(|q| q.is_full()) {
                outbound_full_queues.push("spatial".to_owned());
            }
            if self
                .timeseries_outbound
                .as_ref()
                .is_some_and(|q| q.is_full())
            {
                outbound_full_queues.push("timeseries".to_owned());
            }
            if self.kv_outbound.as_ref().is_some_and(|q| q.is_full()) {
                outbound_full_queues.push("kv".to_owned());
            }
        }
        let outbound_full = !outbound_full_queues.is_empty();

        let engines = EnginesHealth {
            hnsw_collection_count: hnsw_count,
            hnsw_total_vectors: hnsw_vectors,
            csr_node_count: csr_nodes,
            csr_edge_count: csr_edges,
            crdt_collection_count: crdt_collections,
            text_index_count: text_count,
            text_suspended_count,
            text_stale_count,
            fts_degraded_collections,
            pending_deltas,
            outbound_full_queues,
        };

        let last_write_error = self.storage.last_write_error();
        let storage_accessible = last_write_error.is_none();

        let any_primary_emergency = PRIMARY_ENGINES
            .iter()
            .any(|engine| gov.engine_pressure(*engine) == PressureLevel::Emergency);
        let overall = if !storage_accessible
            || gov.global_pressure() == PressureLevel::Emergency
            || self.fts_state.commits.is_fenced()
            || any_primary_emergency
        {
            OverallStatus::Unhealthy
        } else if outbound_full
            || gov.global_pressure() == PressureLevel::Critical
            || gov.worst_engine_pressure() >= PressureLevel::Critical
            || text_suspended_count > 0
            || text_stale_count > 0
        {
            OverallStatus::Degraded
        } else {
            OverallStatus::Healthy
        };

        HealthStatus {
            status: overall,
            storage: StorageHealth {
                accessible: storage_accessible,
                last_write_error,
            },
            memory,
            engines,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::PagedbStorageMem;

    async fn make_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open(storage).await.unwrap()
    }

    #[tokio::test]
    async fn health_empty_db() {
        let db = make_db().await;
        let h = db.health();
        assert_eq!(h.status, OverallStatus::Healthy);
        assert!(h.storage.accessible);
        assert_eq!(h.memory.pressure, "normal");
        assert_eq!(h.engines.hnsw_collection_count, 0);
        assert_eq!(h.engines.pending_deltas, 0);
    }

    #[tokio::test]
    async fn health_with_data() {
        use nodedb_client::{NodeDb, NodeDbGraph};

        let db = make_db().await;
        db.vector_insert("vecs", "v1", &[1.0, 0.0, 0.0], None)
            .await
            .unwrap();
        db.graph_insert_edge(
            "test",
            &nodedb_types::id::NodeId::from_validated("a".to_string()),
            &nodedb_types::id::NodeId::from_validated("b".to_string()),
            "REL",
            None,
        )
        .await
        .unwrap();

        let h = db.health();
        assert_eq!(h.engines.hnsw_collection_count, 1);
        assert_eq!(h.engines.hnsw_total_vectors, 1);
        assert!(h.engines.csr_edge_count >= 1);
    }

    #[tokio::test]
    async fn health_serializes_to_json() {
        let db = make_db().await;
        let h = db.health();
        let json = sonic_rs::to_string_pretty(&h).unwrap();
        assert!(json.contains("\"status\""));
        assert!(json.contains("\"storage\""));
        assert!(json.contains("\"memory\""));
        assert!(json.contains("\"engines\""));
        assert!(json.contains("\"fts\""));
        assert!(json.contains("\"text_suspended_count\""));
        assert!(json.contains("\"text_stale_count\""));
        assert!(json.contains("\"fts_degraded_collections\""));
    }

    #[tokio::test]
    async fn health_pending_deltas_counted() {
        use nodedb_client::NodeDb;
        use nodedb_types::document::Document;

        let db = make_db().await;
        let doc = Document::new("d1");
        db.document_put("docs", doc).await.unwrap();

        let h = db.health();
        assert!(h.engines.pending_deltas > 0);
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "health_tests.rs"]
mod write_health_tests;
