// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite` constructors: `open`, `open_with_config`, `open_with_budget`,
//! and the shared `open_inner` orchestration.
//!
//! Every constructor funnels through `open_inner` with a complete
//! [`LiteConfig`](crate::config::LiteConfig), and `open_inner` is the single
//! place that consumes it. That is deliberate: a constructor that destructured
//! its own subset of the config could silently drop a field, which is how
//! `auto_flush_ms` and `auto_compact_ms` came to be documented as behavior
//! nothing implemented.
//!
//! The constructors return `Arc<Self>` because two of those fields describe
//! background tasks. The tasks hold a `Weak` back-reference and are spawned
//! here from the caller's configuration, so the durability and space bounds the
//! config states hold on the library surface and not only through the FFI and
//! WASM bindings.

use std::num::NonZeroUsize;
use std::sync::{Arc, Mutex};

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::config::LiteConfig;
use crate::engine::columnar::ColumnarEngine;
use crate::engine::fts::FtsState;
use crate::engine::htap::HtapBridge;
use crate::engine::sparse_vector::SparseVectorState;
use crate::engine::strict::StrictEngine;
use crate::engine::vector::{RestoredVectorState, VectorState};
use crate::nodedb::lock_ext::LockExt;
use crate::storage::access::StoreAccess;
use crate::storage::engine::StorageEngine;

use super::restore::CrdtTarget;

use crate::nodedb::core::kv_local::KvLocalState;
use crate::nodedb::core::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Open or create a Lite database backed by the given storage engine.
    ///
    /// Configuration is resolved from environment variables via
    /// [`LiteConfig::from_env()`], falling back to defaults when variables are
    /// absent or malformed. The default auto-flush interval is one second.
    /// The timer schedules flushes without a hard completion deadline.
    ///
    /// The instance's Loro peer id is not a parameter: it is minted on first
    /// open and persisted with the data it authors. A caller-supplied id is
    /// the same constant in every install of an application, which hands two
    /// live replicas one producer identity and has the CRDT merge discard one
    /// of them; and an id that lives only in the caller's argument cannot be
    /// rotated durably when Origin refuses it.
    pub async fn open(storage: S) -> NodeDbResult<Arc<Self>> {
        Self::open_with_config(storage, LiteConfig::from_env()).await
    }

    /// Open with an explicit [`LiteConfig`].
    ///
    /// This is the primary constructor for callers that need control over
    /// memory budgets or the background maintenance intervals. The config is
    /// validated before any storage work happens, so an incoherent budget is
    /// rejected rather than silently over-allocating.
    pub async fn open_with_config(storage: S, config: LiteConfig) -> NodeDbResult<Arc<Self>> {
        Self::open_inner(storage, config).await
    }

    /// Open with a custom memory budget, taking every other setting from
    /// [`LiteConfig::default()`] — including the default auto-flush interval.
    ///
    /// Prefer [`open_with_config`](Self::open_with_config) for new callers.
    pub async fn open_with_budget(storage: S, memory_budget: usize) -> NodeDbResult<Arc<Self>> {
        let config = LiteConfig {
            memory_budget,
            ..LiteConfig::default()
        };
        Self::open_with_config(storage, config).await
    }

    async fn open_inner(storage: S, config: LiteConfig) -> NodeDbResult<Arc<Self>> {
        config.validate()?;
        let (access, config) = super::read_only::settle_access(&storage, config)?;
        Self::open_restored(storage, config, access)
            .await
            .map_err(|error| super::read_only::open_error(error, access))
    }

    /// Restore every engine under `access` and build the database. A
    /// read-only access persists nothing and starts no background task.
    async fn open_restored(
        storage: S,
        config: LiteConfig,
        access: StoreAccess,
    ) -> NodeDbResult<Arc<Self>> {
        let governor = Arc::new(
            nodedb_mem::MemoryGovernor::new(config.to_governor_config())
                .map_err(NodeDbError::config)?,
        );
        #[cfg(not(target_arch = "wasm32"))]
        let sync_enabled = config.sync_enabled;
        let kv_cache_capacity = NonZeroUsize::new(config.kv_cache_capacity)
            .ok_or_else(|| NodeDbError::config("kv_cache_capacity must be greater than 0"))?;
        let kv_local = Arc::new(KvLocalState::new(kv_cache_capacity));

        // Only the outbound sync queues (compiled out on wasm32) consume the cap.
        #[cfg(not(target_arch = "wasm32"))]
        let outbound_queue_cap = config.outbound_queue_cap;

        let storage = Arc::new(storage);
        let checked_strict = StrictEngine::check_stored_keys(Arc::clone(&storage)).await?;
        #[cfg(not(target_arch = "wasm32"))]
        let vector_outbound = {
            let queue = Arc::new(
                crate::sync::VectorOutbound::open_with_cap(
                    Arc::clone(&storage),
                    outbound_queue_cap,
                )
                .await?,
            );
            sync_enabled.then_some(queue)
        };
        #[cfg(not(target_arch = "wasm32"))]
        let fts_outbound = {
            let queue = Arc::new(
                crate::sync::FtsOutbound::open_with_cap(Arc::clone(&storage), outbound_queue_cap)
                    .await?,
            );
            sync_enabled.then_some(queue)
        };
        // Wire per-engine sync outbound queues when sync is enabled (native only).
        #[cfg(not(target_arch = "wasm32"))]
        let outbound_queues = Self::build_outbound_queues(
            &storage,
            sync_enabled,
            outbound_queue_cap,
            vector_outbound,
            fts_outbound,
        )
        .await?;
        #[cfg(not(target_arch = "wasm32"))]
        let columnar_outbound = outbound_queues.columnar_outbound;
        #[cfg(not(target_arch = "wasm32"))]
        let vector_outbound = outbound_queues.vector_outbound;
        #[cfg(not(target_arch = "wasm32"))]
        let fts_outbound_init = outbound_queues.fts_outbound;
        #[cfg(not(target_arch = "wasm32"))]
        let spatial_outbound_init = outbound_queues.spatial_outbound;
        #[cfg(not(target_arch = "wasm32"))]
        let timeseries_outbound_init = outbound_queues.timeseries_outbound;
        #[cfg(not(target_arch = "wasm32"))]
        let kv_outbound = outbound_queues.kv_outbound;

        #[cfg(not(target_arch = "wasm32"))]
        let stream_seq = Arc::new(crate::sync::StreamSeqTracker::load(Arc::clone(&storage)).await?);

        crate::engine::document::history::validate_storage_keys(storage.as_ref()).await?;
        let (sparse_manager, sparse_checkpoint_present) =
            Self::restore_sparse_indices(&storage).await?;
        let (fts_manager, fts_checkpoint_complete) =
            Self::restore_fts_indices(&storage, &governor).await?;
        let fts_state = Arc::new(FtsState::from_restored(fts_manager));
        fts_state.commits.snapshots.set_kv_local(&kv_local);
        fts_state
            .commits
            .snapshots
            .set_limits(config.snapshot_limits);
        let (hnsw_map, hnsw_id_map, hnsw_spans, hnsw_configs) =
            Self::restore_hnsw_indices(&storage).await?;
        let spatial_memory = nodedb_mem::ScopedMemory::new(
            Arc::clone(&governor),
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Spatial,
        );
        let (spatial_manager, spatial_checkpoint_present) =
            Self::restore_spatial_indices(&storage, &spatial_memory).await?;
        let spatial = Arc::new(Mutex::new(spatial_manager));

        // ── Restore Lite identity + CRDT state (snapshots, bitemporal
        // backfill, pending deltas, partial-flush safety, legacy CSR cleanup) ──
        let (crdt, lite_identity, replayed_rows) = Self::restore_identity_and_crdt(
            &storage,
            config.corruption_policy,
            CrdtTarget::for_open(config.sync_enabled, access),
        )
        .await?;

        // ── Restore per-collection CSR indices ──
        let graph_memory = nodedb_mem::ScopedMemory::new(
            Arc::clone(&governor),
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Graph,
        );
        let (csr, csr_restored) = Self::restore_csr_indices(&storage, &graph_memory).await?;

        // ── Restore strict document engine ──
        let strict = StrictEngine::restore_checked(checked_strict);

        // ── Restore columnar engine ──
        let columnar_memory = nodedb_mem::ScopedMemory::new(
            Arc::clone(&governor),
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Columnar,
        );
        #[cfg(not(target_arch = "wasm32"))]
        let mut columnar = ColumnarEngine::restore_with_commits(
            Arc::clone(&storage),
            columnar_memory.clone(),
            Arc::clone(&fts_state.commits),
        )
        .await?;
        #[cfg(target_arch = "wasm32")]
        let columnar = ColumnarEngine::restore_with_commits(
            Arc::clone(&storage),
            columnar_memory.clone(),
            Arc::clone(&fts_state.commits),
        )
        .await?;

        #[cfg(not(target_arch = "wasm32"))]
        {
            if let Some(queue) = &columnar_outbound {
                columnar.set_outbound(Arc::clone(queue));
            }
            if let Some(queue) = &timeseries_outbound_init {
                columnar.set_timeseries_outbound(Arc::clone(queue));
            }
        }

        let snapshots = &fts_state.commits.snapshots;
        crdt.set_snapshots(snapshots);
        snapshots.set_crdt_published(&crdt.published_handle());
        snapshots.set_columnar_collections(&columnar.collections_handle());
        let crdt = Arc::new(Mutex::new(crdt));
        let strict = Arc::new(strict);
        let columnar = Arc::new(columnar);
        let htap = Arc::new(HtapBridge::new());
        let mut restored_timeseries =
            crate::engine::timeseries::engine::TimeseriesEngine::restore(storage.as_ref()).await?;
        restored_timeseries
            .account_restored(Arc::clone(&governor))
            .map_err(NodeDbError::from)?;
        snapshots.set_timeseries_published(&restored_timeseries.published_handle());
        let timeseries = Arc::new(Mutex::new(restored_timeseries));
        let vector_memory = nodedb_mem::ScopedMemory::new(
            Arc::clone(&governor),
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Vector,
        );
        let vector_state = Arc::new(VectorState::from_restored(RestoredVectorState {
            storage: Arc::clone(&storage),
            search_ef: 128,
            indices: hnsw_map,
            id_map: hnsw_id_map,
            spans: hnsw_spans,
            configs: hnsw_configs,
            memory: vector_memory,
        }));
        let sparse_state = Arc::new(SparseVectorState::from_restored(sparse_manager));
        let mut array_engine = crate::engine::array::ArrayEngineState::open(&storage).await?;
        array_engine.set_snapshots(snapshots);
        snapshots.set_array_published(&array_engine.published_handle());
        let array_state = Arc::new(tokio::sync::Mutex::new(array_engine));

        // ── Array CRDT sync state (send path and receive path) — native only ──
        #[cfg(not(target_arch = "wasm32"))]
        let array_sync = Self::build_array_sync_state(&storage, &array_state, access).await?;
        #[cfg(not(target_arch = "wasm32"))]
        let array_schemas = array_sync.array_schemas;
        #[cfg(not(target_arch = "wasm32"))]
        let array_outbound = array_sync.array_outbound;
        #[cfg(not(target_arch = "wasm32"))]
        let array_inbound = array_sync.array_inbound;

        let csr_arc = Arc::new(Mutex::new(csr));
        let query_engine =
            crate::query::LiteQueryEngine::new(crate::query::LiteQueryEngineParams {
                crdt: Arc::clone(&crdt),
                strict: Arc::clone(&strict),
                columnar: Arc::clone(&columnar),
                htap: Arc::clone(&htap),
                storage: Arc::clone(&storage),
                timeseries: Arc::clone(&timeseries),
                vector_state: Arc::clone(&vector_state),
                array_state: Arc::clone(&array_state),
                fts_state: Arc::clone(&fts_state),
                sparse_state: Arc::clone(&sparse_state),
                spatial: Arc::clone(&spatial),
                csr: Arc::clone(&csr_arc),
                governor: Arc::clone(&governor),
                kv_local: Arc::clone(&kv_local),
            });

        // Load the stored user-defined CRS set before any rebuild below
        // resolves an SRID. An index on a custom SRID then rebuilds.
        query_engine
            .crs()
            .load(&*storage)
            .await
            .map_err(NodeDbError::from)?;

        // Wire the outbound queues into the query engine so that SQL-path
        // writes (SpatialOp::Insert, FtsIndexOp, KV, array) also enqueue for sync.
        // The queues exist only on native targets, so only native rebinds the
        // engine as mutable.
        #[cfg(not(target_arch = "wasm32"))]
        let query_engine = {
            let mut query_engine = query_engine;
            if let Some(ref q) = vector_outbound {
                query_engine.set_vector_outbound(Arc::clone(q));
            }
            if let Some(ref q) = fts_outbound_init {
                query_engine.set_fts_outbound(Arc::clone(q));
            }
            if let Some(ref q) = spatial_outbound_init {
                query_engine.set_spatial_outbound(Arc::clone(q));
            }
            if let Some(ref q) = timeseries_outbound_init {
                query_engine.set_timeseries_outbound(Arc::clone(q));
            }
            if let Some(ref q) = kv_outbound {
                query_engine.set_kv_outbound(Arc::clone(q));
            }
            // SQL array writes record through the same emitter as the
            // `NodeDbLite` array API.
            query_engine.set_array_outbound(Arc::clone(&array_outbound));
            query_engine
        };

        let sync_gate = Arc::clone(&query_engine.sync_gate);
        let csr_published = Arc::clone(&query_engine.csr_published);
        let last_flushed_source_seq =
            std::sync::atomic::AtomicU64::new(fts_state.commits.snapshots.source_seq());
        let db = Self {
            storage,
            vector_state,
            csr: csr_arc,
            csr_published,
            crdt,
            governor,
            vector_mem_token: Mutex::new(None),
            graph_mem_token: Mutex::new(None),
            crdt_mem_token: Mutex::new(None),
            query_engine,
            fts_state,
            sparse_state,
            spatial,
            strict,
            columnar,
            htap,
            timeseries,
            array_state,
            #[cfg(not(target_arch = "wasm32"))]
            array_schemas,
            #[cfg(not(target_arch = "wasm32"))]
            array_outbound,
            #[cfg(not(target_arch = "wasm32"))]
            array_inbound,
            #[cfg(not(target_arch = "wasm32"))]
            stream_seq,
            #[cfg(not(target_arch = "wasm32"))]
            columnar_outbound,
            #[cfg(not(target_arch = "wasm32"))]
            vector_outbound,
            #[cfg(not(target_arch = "wasm32"))]
            fts_outbound: fts_outbound_init,
            #[cfg(not(target_arch = "wasm32"))]
            spatial_outbound: spatial_outbound_init,
            #[cfg(not(target_arch = "wasm32"))]
            timeseries_outbound: timeseries_outbound_init,
            #[cfg(not(target_arch = "wasm32"))]
            kv_outbound,
            identity: Mutex::new(lite_identity),
            identity_change: tokio::sync::Mutex::new(()),
            flush_lock: tokio::sync::Mutex::new(()),
            kv_local,
            sync_gate,
            tasks: crate::tasks::TaskRegistry::default(),
            purge_handlers: std::sync::Mutex::new(Vec::new()),
            last_flushed_source_seq,
            pending_purge_horizon: std::sync::atomic::AtomicI64::new(i64::MAX),
            #[cfg(all(not(target_arch = "wasm32"), feature = "sync"))]
            sync_client: Mutex::new(None),
            #[cfg(not(target_arch = "wasm32"))]
            shape_lock: Arc::new(tokio::sync::Mutex::new(())),
        };

        // Remove index entries of the pre-catalog layout, load the secondary
        // indexes, then rebuild those whose stored entries may not match their
        // rows (see `index::legacy` and `index::rebuild`).
        {
            let mut known: std::collections::BTreeSet<String> = db
                .crdt
                .lock_or_recover()
                .collection_names()
                .into_iter()
                .collect();
            known.extend(db.strict.collection_names());
            known.extend(db.columnar.collection_names()?);
            let persisted_metas =
                crate::nodedb::collection::ddl::load_persisted_collection_metas(&*db.storage)
                    .await?;
            for (name, meta) in &persisted_metas {
                db.query_engine
                    .set_schema_version(name, meta.descriptor_version);
            }
            known.extend(persisted_metas.into_keys());
            // Nothing reads the old entries, so a read-only open keeps them.
            if access.persists() {
                crate::index::legacy::clear_legacy_entries(&*db.storage, &known).await?;
            }
            let indexes = &db.query_engine.indexes;
            let loaded = indexes.load(&*db.storage, access).await?;
            crate::index::rebuild::rebuild_at_open(
                indexes,
                &*db.storage,
                &db.fts_state.commits,
                &db.crdt,
                &db.strict,
                loaded.rebuild_all,
                access,
            )
            .await?;
        }

        // Ordinary CRDT postings can reuse compatible checkpoints. Durable strict
        // and valid-time sources replace their postings on every open.
        {
            let fts_empty = db.fts_state.manager.lock_or_recover().is_empty();
            if fts_empty || !fts_checkpoint_complete {
                db.rebuild_text_indices().await?;
            }
            if !sparse_checkpoint_present {
                db.rebuild_sparse_checkpoint(access).await?;
            }
            db.rebuild_authoritative_text_indices().await?;
            for (collection, rows) in &replayed_rows {
                if db.strict.schema(collection).is_some()
                    || crate::engine::document::history::ops::is_bitemporal(
                        db.storage.as_ref(),
                        collection,
                    )
                    .await?
                {
                    continue;
                }
                // The replay runs at open, before any reader exists.
                let ts = crate::engine::fts::manager::TextStamp::UNVERSIONED;
                db.reindex_documents_local(collection, rows.iter().map(String::as_str), ts)?;
            }
            db.mark_fts_trusted_if_clean();
        }

        // Rebuild every R-tree when no checkpoint exists, or when the stored
        // checkpoint is behind the committed spatial source rows: a crash or
        // a fence after a spatial commit leaves it so.
        let spatial_current = spatial_checkpoint_present
            && crate::engine::spatial::trust::is_complete(db.storage.as_ref()).await?;
        if !spatial_current {
            db.rebuild_spatial_indices().await?;
        }

        // Rewrite any edges left over from the legacy pre-EdgeId batch-insert
        // key format to the EdgeId-keyed form, once. Guarded by a Meta
        // marker; a no-op scan after the first successful run. Failing this
        // fails the open, the same way the other restore steps above do.
        db.migrate_legacy_edge_keys(access).await?;

        // Rebuild CSR graph indices when no checkpoint exists, when one the
        // catalog names did not restore, or when the stored checkpoints are
        // behind the committed edge rows: a crash or a fence after an edge
        // commit leaves them so. Pass 1 reads CRDT edge documents. Pass 2
        // reads Namespace::GraphHistory for bitemporal collections. The
        // rebuild installs the node labels from their source rows.
        // The guard is a statement temporary, so it is released before the
        // rebuild awaits. `db` is not shared yet, so the check cannot go
        // stale before the rebuild runs.
        let csr_empty = db.csr.lock_or_recover().is_empty();
        let csr_current = csr_restored
            && crate::engine::graph::checkpoint::is_complete(db.storage.as_ref()).await?;
        if csr_empty || !csr_current {
            db.rebuild_graph_indices().await?;
        }

        // ── Spawn the background maintenance tasks the config asked for ──
        // Both hold a `Weak` handle, so they stop when the last `Arc` returned
        // from here is dropped. A zero interval spawns nothing. A read-only
        // database starts neither, and refuses every write from here on.
        let db = Arc::new(db);
        if access.persists() {
            db.start_auto_flush(config.auto_flush_ms);
            db.start_auto_compact(config.auto_compact_ms);
        } else {
            db.fts_state.commits.refuse_writes();
        }

        Ok(db)
    }
}
