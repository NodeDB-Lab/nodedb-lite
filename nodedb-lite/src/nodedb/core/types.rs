// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite` struct definition and storage key constants.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_mem::{MemoryGovernor, ReservationToken};

#[cfg(feature = "columnar")]
use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
#[cfg(feature = "graph")]
use crate::engine::graph::published::{CsrMap, CsrPublished};
#[cfg(feature = "graph")]
use crate::engine::graph::tracker::CsrTrackerHandle;
use crate::engine::htap::HtapBridge;
use crate::engine::sparse_vector::SparseVectorState;
use crate::engine::strict::StrictEngine;
#[cfg(feature = "vector")]
use crate::engine::vector::VectorState;
use crate::storage::engine::StorageEngine;

/// Storage key constants.
pub(crate) const META_HNSW_COLLECTIONS: &[u8] = b"meta:hnsw_collections";
/// The system-time spans of every HNSW index's nodes, in `Namespace::Vector`.
pub(crate) const VECTOR_SPANS_KEY: &[u8] = b"hnsw_spans";
/// Legacy single-CSR checkpoint key (pre-0.1.0). Ignored on open; deleted if present.
pub(crate) const META_CSR_LEGACY: &[u8] = b"meta:csr_checkpoint";
/// List of collection names that have a CSR checkpoint (MessagePack Vec<String>).
pub(crate) const META_CSR_COLLECTIONS: &[u8] = b"meta:csr_collections";
pub(crate) const META_CRDT_DELTAS: &[u8] = b"crdt:pending_deltas";
/// Last flushed mutation_id — used for partial flush safety.
pub(crate) const META_LAST_FLUSHED_MID: &[u8] = b"meta:last_flushed_mid";

/// NodeDB-Lite — the embedded edge database.
///
/// Fully capable of vector search, graph traversal, and document CRUD
/// entirely offline. Optional sync to Origin via WebSocket.
pub struct NodeDbLite<S: StorageEngine> {
    pub(crate) storage: Arc<S>,
    /// Shared HNSW runtime state (indices, ID map, search_ef).
    #[cfg(feature = "vector")]
    pub(crate) vector_state: Arc<VectorState<S>>,
    /// Per-collection CSR graph indices, keyed by collection name.
    #[cfg(feature = "graph")]
    pub(crate) csr: CsrMap,
    /// Immutable published CSR directory captured at snapshot cuts.
    #[cfg(feature = "graph")]
    pub(crate) csr_published: Arc<Mutex<Arc<CsrPublished>>>,
    /// Incremental CSR memory accounting and dirty-flush state.
    #[cfg(feature = "graph")]
    pub(crate) csr_state: CsrTrackerHandle,
    /// CRDT engine for delta generation and sync.
    /// Arc-wrapped for sharing with the query engine's TableProvider.
    pub(crate) crdt: Arc<Mutex<CrdtEngine>>,
    /// Memory budget governor.
    pub(crate) governor: Arc<MemoryGovernor>,
    /// Held reservation for HNSW vector-index memory, last reported by
    /// `update_memory_stats`. Replaced (drop old, charge new) on every
    /// report so accounting tracks the current footprint, not the sum of
    /// every report.
    pub(crate) vector_mem_token: Mutex<Option<ReservationToken>>,
    /// Held reservation for CSR graph-index memory. Same replace-on-report
    /// discipline as `vector_mem_token`.
    pub(crate) graph_mem_token: Mutex<Option<ReservationToken>>,
    /// Held reservation for CRDT/Loro memory. Same replace-on-report
    /// discipline as `vector_mem_token`.
    pub(crate) crdt_mem_token: Mutex<Option<ReservationToken>>,
    /// Held reservation for KV read-cache + write-buffer memory. Same
    /// replace-on-report discipline as `vector_mem_token`.
    pub(crate) kv_mem_token: Mutex<Option<ReservationToken>>,
    /// SQL query engine (DataFusion over Loro documents and strict collections).
    #[cfg(feature = "sql")]
    pub(crate) query_engine: crate::query::LiteQueryEngine<S>,
    /// Shared FTS runtime state.
    pub(crate) fts_state: Arc<FtsState>,
    /// Shared sparse-vector inverted index state.
    pub(crate) sparse_state: Arc<SparseVectorState>,
    /// Spatial R-tree indexes for geometry fields.
    #[cfg(feature = "spatial")]
    pub(crate) spatial: Arc<Mutex<crate::engine::spatial::SpatialIndexManager>>,
    /// Strict document engine (Binary Tuple collections).
    /// Arc-wrapped for sharing with the query engine's StrictTableProvider.
    pub(crate) strict: Arc<StrictEngine<S>>,
    /// Columnar engine (compressed segment collections).
    /// Arc-wrapped for sharing with the query engine's ColumnarTableProvider.
    #[cfg(feature = "columnar")]
    pub(crate) columnar: Arc<ColumnarEngine<S>>,
    /// HTAP bridge: CDC from strict → columnar materialized views.
    pub(crate) htap: Arc<HtapBridge>,
    /// Lite timeseries engine.
    pub(crate) timeseries: Arc<Mutex<crate::engine::timeseries::engine::TimeseriesEngine>>,
    /// Array engine in-memory state (storage-agnostic; calls via NodeDbLite methods).
    ///
    /// `Arc`-wrapped so it can be shared with [`crate::sync::array::LiteApplyEngine`]
    /// for the inbound receive path without borrowing `NodeDbLite`.
    #[cfg(feature = "array")]
    pub(crate) array_state: Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    /// Per-array [`SchemaDoc`] registry (persisted Loro snapshots).
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    pub(crate) array_schemas: Arc<crate::sync::array::SchemaRegistry<S>>,
    /// Array CRDT send path: op-log + pending queue emitters.
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    pub(crate) array_outbound: Arc<crate::sync::array::ArrayOutbound<S>>,
    /// Array CRDT receive path: applies inbound wire messages from Origin.
    ///
    /// Owns the shared replica identity and the per-array catch-up tracker.
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    pub(crate) array_inbound: Arc<crate::sync::array::ArrayInbound<S>>,
    /// Per-stream monotonic sequence frontier for outbound frame stamping.
    ///
    /// Loaded once from `Namespace::Meta` at `open()` and never reset on
    /// reconnect. The 7b outbound push path calls `stream_seq.next_seq(stream_id)`
    /// to obtain a durable, monotonically-increasing seq for each frame. The 7b
    /// inbound ack path calls `stream_seq.record_ack(stream_id, seq)` to advance
    /// the acknowledged frontier.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) stream_seq: Arc<crate::sync::StreamSeqTracker<S>>,
    /// Durable outbound queue for columnar insert sync. `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) columnar_outbound: Option<Arc<crate::sync::ColumnarOutbound<S>>>,
    /// Durable outbound queue for vector insert/delete sync. `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) vector_outbound: Option<Arc<crate::sync::VectorOutbound<S>>>,
    /// Durable outbound queue for FTS index/delete sync. `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fts_outbound: Option<Arc<crate::sync::FtsOutbound<S>>>,
    /// Durable outbound queue for spatial geometry insert/delete sync. `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) spatial_outbound: Option<Arc<crate::sync::SpatialOutbound<S>>>,
    /// Durable outbound queue for timeseries-profile columnar insert sync. `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) timeseries_outbound: Option<Arc<crate::sync::TimeseriesOutbound<S>>>,
    /// Durable outbound queue for KV write sync. `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) kv_outbound: Option<Arc<crate::sync::KvOutbound<S>>>,
    /// This instance's durable identity: `lite_id`, `epoch`, and the Loro peer
    /// id every local operation is authored under.
    ///
    /// Loaded at `open()` via `LiteIdentity::load_or_create` and mutable
    /// thereafter: Origin can refuse the peer id as another replica's, or
    /// report the whole producer identity as forked, and both are recovered by
    /// replacing the identity in place rather than by reopening the database.
    /// Every change is persisted before it is adopted, so a rotation cannot be
    /// forgotten across a restart and resurrect an id Origin already refused.
    pub(crate) identity: Mutex<crate::identity::LiteIdentity>,
    /// Serializes identity replacements against each other.
    ///
    /// Replacing an identity spans an await (it persists before it is adopted),
    /// which `identity`'s guard cannot. Two refusals in flight would otherwise
    /// interleave — each minting from the same starting value, the second
    /// overwriting the first — leaving the documents re-authored under an id
    /// the persisted record no longer names.
    pub(crate) identity_change: tokio::sync::Mutex<()>,
    /// Serializes `flush` calls against each other.
    ///
    /// A flush plans its CRDT writes under the `crdt` guard, releases it while
    /// the batch commits, then re-takes it to record what is now durable — a
    /// span no `std::sync` guard can cover. Two flushes in flight would each
    /// plan from the same bookkeeping and hand out the same update sequence,
    /// so one batch's checkpoint could retire entries the other had just
    /// written under those numbers, leaving updates on disk that no later
    /// checkpoint knows to delete. Serializing them keeps the sequence a
    /// single writer's to allocate.
    pub(crate) flush_lock: tokio::sync::Mutex<()>,
    /// The KV write buffer and read cache, shared with the query engine so a
    /// SQL-path `TRUNCATE` forgets what they hold for the cleared collection.
    pub(crate) kv_local: Arc<super::kv_local::KvLocalState>,
    /// Optional per-document sync gate. When set, each document write consults
    /// it; documents the gate rejects are kept local-only — excluded from the
    /// CRDT delta push, the FTS index sync, and the vector insert sync. Used by
    /// hosts (e.g. ma8e) to keep confidential entries from leaving the machine.
    /// Set-once-at-startup; read on every write, so `RwLock` keeps reads cheap.
    pub(crate) sync_gate: Arc<std::sync::RwLock<Option<Arc<dyn SyncGate>>>>,
    /// Active local authentication context for offline `$auth.*` RLS evaluation.
    /// Shared with `query_engine` so SQL and direct API calls observe updates immediately.
    pub(crate) auth_context: crate::auth::AuthContextSlot,
    /// Registered local RLS policies evaluated against `auth_context`.
    pub(crate) rls_policies: crate::auth::RlsPolicyRegistry,
    /// Cached offline JWKS verifier with TTL and stale-grace fallback.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) jwks_cache: Mutex<crate::auth::JwksCache>,
    /// Background tasks started by this database: auto-flush, auto-compact,
    /// and the sync loop.
    ///
    /// Every long-lived task registers here so [`NodeDbLite::shutdown`] can
    /// stop it before the host drops its async runtime. A task left detached
    /// keeps polling through that teardown.
    pub(crate) tasks: crate::tasks::TaskRegistry,
    /// Handlers `NodeDb::on_collection_purged` registered. Each runs once the
    /// local state of a collection Origin purged is gone.
    pub(crate) purge_handlers:
        std::sync::Mutex<Vec<nodedb_client::traits::document::CollectionPurgedHandler>>,
    /// `fts_state.commits.snapshots.source_seq()` at the last completed flush
    /// (or at open).
    pub(crate) last_flushed_source_seq: std::sync::atomic::AtomicU64,
    /// Snapshot horizon at which `purge_index_versions` left unpurged ended
    /// versions (non-bitemporal index entries or transient FTS history), or
    /// `i64::MAX` when no ended versions are waiting on a pin to drop.
    pub(crate) pending_purge_horizon: std::sync::atomic::AtomicI64,
    /// Active background sync client while `start_sync` is running.
    #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
    pub(crate) sync_client: Mutex<Option<Arc<crate::sync::SyncClient>>>,
    /// Serializes shape-set storage writes with `SyncClient` shape updates
    /// across `.await` boundaries.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) shape_lock: Arc<tokio::sync::Mutex<()>>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Whether any in-memory write buffer, CRDT state, index, columnar
    /// memtable, FTS source sequence, or outbound staging buffer has
    /// uncommitted changes that need flushing to storage.
    pub fn is_dirty(&self) -> bool {
        use crate::nodedb::lock_ext::LockExt;
        use std::sync::atomic::Ordering;

        if !self.kv_local.write_buf.lock_or_recover().ops.is_empty() {
            return true;
        }
        if self.crdt.lock_or_recover().has_dirty_state() {
            return true;
        }
        #[cfg(feature = "sql")]
        if self.query_engine.indexes.has_dirty() {
            return true;
        }
        #[cfg(feature = "columnar")]
        if self.columnar.has_dirty() {
            return true;
        }
        if self.fts_state.commits.snapshots.source_seq()
            != self.last_flushed_source_seq.load(Ordering::Acquire)
        {
            return true;
        }
        if self.has_pending_version_purge() {
            return true;
        }
        #[cfg(feature = "graph")]
        if self.csr_state.lock_or_recover().is_dirty() {
            return true;
        }
        #[cfg(feature = "vector")]
        if self.vector_state.has_dirty() {
            return true;
        }
        #[cfg(feature = "spatial")]
        if self.spatial.lock_or_recover().is_dirty() {
            return true;
        }
        #[cfg(feature = "fts")]
        if self.fts_state.manager.lock_or_recover().is_dirty() {
            return true;
        }
        if self.sparse_state.manager.lock_or_recover().is_dirty() {
            return true;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if self.fts_outbound.as_ref().is_some_and(|q| q.has_staged()) {
            return true;
        }
        #[cfg(not(target_arch = "wasm32"))]
        if self
            .spatial_outbound
            .as_ref()
            .is_some_and(|q| q.has_staged())
        {
            return true;
        }
        false
    }

    /// Whether a prior flush left ended index versions held behind a snapshot
    /// pin that can now be purged because the snapshot horizon has advanced.
    pub(crate) fn has_pending_version_purge(&self) -> bool {
        let held_at = self
            .pending_purge_horizon
            .load(std::sync::atomic::Ordering::Acquire);
        held_at != i64::MAX && self.fts_state.commits.snapshots.horizon() > held_at
    }
}

/// Per-document policy deciding whether a write may leave this node via sync.
///
/// Returning `false` keeps the document local-only: it is still written to local
/// CRDT state, the local FTS index, and the local vector index (so local reads
/// and search work), but it is excluded from every outbound sync channel.
pub trait SyncGate: Send + Sync {
    /// Decide whether a document write should be synced. Called with the
    /// collection name and the document's fields (so the policy can inspect,
    /// e.g., a `share` field).
    fn should_sync(&self, collection: &str, fields: &HashMap<String, nodedb_types::Value>) -> bool;
}

#[cfg(all(test, feature = "vector"))]
#[path = "types_tests.rs"]
mod tests;
