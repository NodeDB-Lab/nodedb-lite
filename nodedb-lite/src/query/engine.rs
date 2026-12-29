//! Lite query engine: SQL via nodedb-sql over local engines.
//!
//! Parses SQL with nodedb-sql, then executes against CRDT, strict,
//! and columnar engines directly — no DataFusion dependency.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[cfg(feature = "array")]
use nodedb_array::schema::ArraySchema;
use nodedb_crs::CrsContext;
use nodedb_mem::MemoryGovernor;
use nodedb_sql::types::*;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::crs::CrsCatalog;
#[cfg(feature = "columnar")]
use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
#[cfg(feature = "graph")]
use crate::engine::graph::published::{CsrMap, CsrPublished};
#[cfg(feature = "graph")]
use crate::engine::graph::tracker::{CsrTracker, CsrTrackerHandle};
use crate::engine::htap::HtapBridge;
use crate::engine::sparse_vector::SparseVectorState;
#[cfg(feature = "spatial")]
use crate::engine::spatial::SpatialIndexManager;
use crate::engine::strict::StrictEngine;
#[cfg(feature = "vector")]
use crate::engine::vector::VectorState;
use crate::error::LiteError;
use crate::nodedb::{KvLocalState, LockExt};
use crate::sequence::LiteSequenceRegistry;
use crate::storage::engine::StorageEngine;

use super::catalog::LiteCatalog;
use super::meta_ops::CancellationRegistry;

/// Lite-side query engine.
pub struct LiteQueryEngine<S: StorageEngine> {
    _source_owner: Arc<crate::engine::fts::critical::SourceCommitOwner>,
    pub(in crate::query) crdt: Arc<Mutex<CrdtEngine>>,
    pub(in crate::query) strict: Arc<StrictEngine<S>>,
    #[cfg(feature = "columnar")]
    pub(in crate::query) columnar: Arc<ColumnarEngine<S>>,
    pub(in crate::query) htap: Arc<HtapBridge>,
    pub(in crate::query) storage: Arc<S>,
    pub(in crate::query) timeseries:
        Arc<Mutex<crate::engine::timeseries::engine::TimeseriesEngine>>,
    #[cfg(feature = "vector")]
    pub(crate) vector_state: Arc<VectorState<S>>,
    #[cfg(feature = "array")]
    pub(crate) array_state: Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    pub(crate) fts_state: Arc<FtsState>,
    /// Sparse-vector inverted index state, shared with the owning `NodeDbLite`.
    pub(crate) sparse_state: Arc<SparseVectorState>,
    #[cfg(feature = "spatial")]
    pub(in crate::query) spatial: Arc<Mutex<SpatialIndexManager>>,
    pub(crate) cancellation: CancellationRegistry,
    /// Per-collection CSR graph indices shared with the owning NodeDbLite.
    #[cfg(feature = "graph")]
    pub(crate) csr: CsrMap,
    /// Published directory of frozen per-collection CSR snapshots.
    #[cfg(feature = "graph")]
    pub(crate) csr_published: Arc<Mutex<Arc<CsrPublished>>>,
    /// Incremental CSR memory accounting and dirty-flush state.
    #[cfg(feature = "graph")]
    pub(crate) csr_state: CsrTrackerHandle,
    /// The edge write gates of `csr`. The owning `NodeDbLite` graph API
    /// takes these gates too, so an API edge unit and a SQL edge unit on
    /// one collection never interleave.
    #[cfg(feature = "graph")]
    pub(crate) edge_write_gates: crate::nodedb::graph_edges::EdgeWriteGates,
    /// Memory budget governor, shared with the owning NodeDbLite.
    pub(crate) governor: Arc<MemoryGovernor>,
    /// Sequence registry backing `nextval` / `currval` / `setval` in a
    /// SELECT list. Definitions are registered through
    /// `LiteQueryEngine::sequences`; counters live in memory.
    pub(crate) sequences: Arc<LiteSequenceRegistry>,
    /// This store's `MetaOp::WalAppend` LSN allocator.
    pub(in crate::query) wal_lsn: crate::query::meta_ops::distributed::WalLsn,
    /// The open transaction block, found from the admission it holds.
    pub(crate) txn_blocks: Arc<super::txn::block::TxnRegistry>,
    /// The public KV API's write buffer and read cache. A SQL-path `TRUNCATE`
    /// forgets what they hold for the cleared collection.
    pub(in crate::query) kv_local: Arc<KvLocalState>,
    /// Secondary-index definitions and entries. The CRDT store maintains them
    /// on every row write; flush persists them with the CRDT state.
    pub(crate) indexes: Arc<crate::index::IndexCatalog>,
    /// The user-defined CRSs every expression and filter evaluation resolves
    /// against. The owning `NodeDbLite` reads the same catalog.
    pub(crate) crs: Arc<CrsCatalog>,
    /// The compiled field rules of each schemaless collection a write reached.
    pub(in crate::query) field_rule_cache: Arc<super::document_ops::field_rules::FieldRulesCache>,
    /// Current `CollectionMeta.descriptor_version` per collection.
    pub(crate) schema_versions: Arc<Mutex<HashMap<String, u64>>>,
    /// Durable outbound queue for FTS sync — `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fts_outbound: Option<Arc<crate::sync::FtsOutbound<S>>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) vector_outbound: Option<Arc<crate::sync::VectorOutbound<S>>>,
    pub(crate) sync_gate: Arc<std::sync::RwLock<Option<Arc<dyn crate::nodedb::SyncGate>>>>,
    /// Shared local authentication context for offline `$auth.*` RLS evaluation.
    pub(crate) auth_context: crate::auth::AuthContextSlot,
    /// Shared local RLS policy registry.
    pub(crate) rls_policies: crate::auth::RlsPolicyRegistry,
    /// Durable outbound queue for spatial sync — `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) spatial_outbound: Option<Arc<crate::sync::SpatialOutbound<S>>>,
    /// Durable outbound queue for KV write sync — `None` when sync is disabled.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) kv_outbound: Option<Arc<crate::sync::KvOutbound<S>>>,
    /// Durable native timeseries queue shared with the owning database.
    #[cfg(not(target_arch = "wasm32"))]
    pub(in crate::query) timeseries_outbound: Option<Arc<crate::sync::TimeseriesOutbound<S>>>,
    /// The array sync emitter the owning `NodeDbLite` writes through. `None`
    /// in an engine built without a `NodeDbLite`.
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    pub(crate) array_outbound: Option<Arc<crate::sync::array::ArrayOutbound<S>>>,
}

/// Construction fields for [`LiteQueryEngine::new`].
pub struct LiteQueryEngineParams<S: StorageEngine> {
    pub crdt: Arc<Mutex<CrdtEngine>>,
    pub strict: Arc<StrictEngine<S>>,
    #[cfg(feature = "columnar")]
    pub columnar: Arc<ColumnarEngine<S>>,
    pub htap: Arc<HtapBridge>,
    pub storage: Arc<S>,
    pub timeseries: Arc<Mutex<crate::engine::timeseries::engine::TimeseriesEngine>>,
    #[cfg(feature = "vector")]
    pub vector_state: Arc<VectorState<S>>,
    #[cfg(feature = "array")]
    pub array_state: Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    pub fts_state: Arc<FtsState>,
    pub sparse_state: Arc<SparseVectorState>,
    #[cfg(feature = "spatial")]
    pub spatial: Arc<Mutex<SpatialIndexManager>>,
    #[cfg(feature = "graph")]
    pub csr: CsrMap,
    pub governor: Arc<MemoryGovernor>,
    pub kv_local: Arc<KvLocalState>,
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn set_timeseries_outbound(
        &mut self,
        queue: Arc<crate::sync::TimeseriesOutbound<S>>,
    ) {
        self.timeseries_outbound = Some(queue);
    }

    pub fn new(params: LiteQueryEngineParams<S>) -> Self {
        let crs = Arc::new(CrsCatalog::new());
        let indexes = Arc::new(crate::index::IndexCatalog::with_crs(Arc::clone(&crs)));
        params
            .crdt
            .lock_or_recover()
            .set_index_catalog(Arc::clone(&indexes));
        params.strict.set_index_catalog(Arc::clone(&indexes));
        params.strict.set_text_state(Arc::clone(&params.fts_state));
        params.kv_local.set_index_catalog(Arc::clone(&indexes));
        #[cfg(feature = "vector")]
        params
            .vector_state
            .set_strict_engine(Arc::clone(&params.strict));
        #[cfg(feature = "vector")]
        params
            .vector_state
            .set_snapshots(Arc::clone(&params.fts_state.commits.snapshots));
        let snapshots = &params.fts_state.commits.snapshots;
        snapshots.set_kv_local(&params.kv_local);
        #[cfg(feature = "columnar")]
        snapshots.set_columnar_collections(&params.columnar.collections_handle());
        snapshots.set_timeseries_published(&params.timeseries.lock_or_recover().published_handle());
        {
            let crdt = params.crdt.lock_or_recover();
            crdt.set_snapshots(snapshots);
            snapshots.set_crdt_published(&crdt.published_handle());
        }
        #[cfg(feature = "graph")]
        let (csr_published, csr_state) = {
            let map = params.csr.lock_or_recover();
            (
                Arc::new(Mutex::new(Arc::new(CsrPublished::from_map(&map)))),
                Arc::new(Mutex::new(CsrTracker::from_map(&map))),
            )
        };
        #[cfg(feature = "graph")]
        snapshots.set_csr_published(&csr_published);
        #[cfg(feature = "array")]
        if let Ok(mut array) = params.array_state.try_lock() {
            array.set_snapshots(snapshots);
            snapshots.set_array_published(&array.published_handle());
        }
        Self {
            _source_owner: params.fts_state.commits.owner(),
            crdt: params.crdt,
            strict: params.strict,
            #[cfg(feature = "columnar")]
            columnar: params.columnar,
            htap: params.htap,
            storage: params.storage,
            timeseries: params.timeseries,
            #[cfg(feature = "vector")]
            vector_state: params.vector_state,
            #[cfg(feature = "array")]
            array_state: params.array_state,
            fts_state: params.fts_state,
            sparse_state: params.sparse_state,
            #[cfg(feature = "spatial")]
            spatial: params.spatial,
            cancellation: CancellationRegistry::new(),
            #[cfg(feature = "graph")]
            csr: params.csr,
            #[cfg(feature = "graph")]
            csr_published,
            #[cfg(feature = "graph")]
            csr_state,
            #[cfg(feature = "graph")]
            edge_write_gates: crate::nodedb::graph_edges::EdgeWriteGates::default(),
            governor: params.governor,
            sequences: Arc::new(LiteSequenceRegistry::new()),
            wal_lsn: crate::query::meta_ops::distributed::WalLsn::new(),
            txn_blocks: Arc::default(),
            kv_local: params.kv_local,
            indexes,
            crs,
            field_rule_cache: Arc::default(),
            schema_versions: Arc::default(),
            #[cfg(not(target_arch = "wasm32"))]
            fts_outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
            vector_outbound: None,
            sync_gate: Arc::new(std::sync::RwLock::new(None)),
            auth_context: crate::auth::AuthContextSlot::new(),
            rls_policies: crate::auth::RlsPolicyRegistry::new(),
            #[cfg(not(target_arch = "wasm32"))]
            spatial_outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
            kv_outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
            timeseries_outbound: None,
            #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
            array_outbound: None,
        }
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn set_vector_outbound(&mut self, queue: Arc<crate::sync::VectorOutbound<S>>) {
        self.vector_outbound = Some(queue);
    }

    /// Wire the durable FTS outbound queue so SQL-path spatial writes are sync-tracked.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_fts_outbound(&mut self, q: Arc<crate::sync::FtsOutbound<S>>) {
        self.fts_outbound = Some(q);
    }

    /// Wire the durable spatial outbound queue so SQL-path spatial writes are sync-tracked.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_spatial_outbound(&mut self, q: Arc<crate::sync::SpatialOutbound<S>>) {
        self.spatial_outbound = Some(q);
    }

    /// Wire the durable KV outbound queue so SQL-path KV writes are sync-tracked.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_kv_outbound(&mut self, q: Arc<crate::sync::KvOutbound<S>>) {
        self.kv_outbound = Some(q);
    }

    /// Wire the array sync emitter so SQL-path array writes are sync-tracked.
    #[cfg(all(not(target_arch = "wasm32"), feature = "array"))]
    pub fn set_array_outbound(&mut self, q: Arc<crate::sync::array::ArrayOutbound<S>>) {
        self.array_outbound = Some(q);
    }

    /// The user-defined CRS catalog.
    pub fn crs(&self) -> &Arc<CrsCatalog> {
        &self.crs
    }

    /// A CRS context for one statement.
    pub(crate) fn crs_context(&self) -> CrsContext<'static> {
        self.crs.context()
    }

    /// The sequence registry SELECT-list accessors read and advance.
    pub fn sequences(&self) -> &Arc<LiteSequenceRegistry> {
        &self.sequences
    }

    /// No-op — collections are auto-discovered via catalog.
    pub fn register_collection(&self, _name: &str) {}
    /// No-op — collections are auto-discovered via catalog.
    pub fn register_strict_collection(&self, _name: &str) {}
    /// No-op — collections are auto-discovered via catalog.
    pub fn register_all_collections(&self) {}
    /// No-op — collections are auto-discovered via catalog.
    pub fn register_columnar_collection(&self, _name: &str) {}

    /// The columnar engine this query engine writes through.
    #[cfg(feature = "columnar")]
    pub(crate) fn columnar_engine(&self) -> &ColumnarEngine<S> {
        &self.columnar
    }

    /// Execute a SQL query and return results.
    pub async fn execute_sql(&self, sql: &str) -> Result<QueryResult, LiteError> {
        self.execute_sql_with_params(sql, &[]).await
    }

    /// Execute a SQL query with bound `$N` parameters and return results.
    ///
    /// Each `Value` in `params` is bound to the corresponding `$1`, `$2`, …
    /// placeholder in `sql` at the AST level before planning. A typed value
    /// binds with its type. A value no SQL parameter spells is a
    /// `BadRequest`.
    ///
    /// Each statement commits on its own. A transaction-control statement
    /// is refused: a block needs session state.
    pub async fn execute_sql_with_params(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<QueryResult, LiteError> {
        if let Some(control) = super::txn::control::classify(sql) {
            return Err(super::txn::execute::requires_session(&control));
        }
        if crate::storage::snapshot_scope::in_snapshot_scope() {
            if let Some(result) = self.try_handle_ddl(sql).await {
                return result;
            }
            let (plans, _) = self.plan_statement(sql, params).await?;
            return self.execute_plans(&plans).await;
        }
        if super::ddl::dispatch::claims_ddl(sql) && super::txn::routing::ddl_reads_only(sql) {
            let pin = self.capture_snapshot_pin().await?;
            if let Some(result) =
                crate::storage::snapshot_scope::with_snapshot_scope(pin, self.try_handle_ddl(sql))
                    .await
            {
                return result;
            }
        } else if let Some(result) = self.try_handle_ddl(sql).await {
            return result;
        }
        let pin = self.capture_snapshot_pin().await?;
        let (plans, _) = crate::storage::snapshot_scope::with_snapshot_scope(
            crate::storage::pinned_read::SharedPin::clone(&pin),
            self.plan_statement(sql, params),
        )
        .await?;
        if plans.iter().any(plan_mutates_source) {
            drop(pin);
            self.execute_plans(&plans).await
        } else {
            crate::storage::snapshot_scope::with_snapshot_scope(pin, self.execute_plans(&plans))
                .await
        }
    }

    pub(in crate::query) async fn capture_snapshot_pin(
        &self,
    ) -> Result<crate::storage::pinned_read::SharedPin, LiteError> {
        Ok(crate::storage::pinned_read::SharedPin::new(
            self.storage
                .begin_snapshot_read(&self.fts_state.commits.snapshots)
                .await?,
        ))
    }

    async fn execute_plans(&self, plans: &[SqlPlan]) -> Result<QueryResult, LiteError> {
        // One statement can plan to several units: `TRUNCATE a, b` yields one
        // plan per collection. Every unit runs; the last result is the answer.
        let mut result = QueryResult::empty();
        for plan in plans {
            result = self.execute_plan(plan).await?;
        }
        Ok(result)
    }

    /// Plan `sql` with `params` bound, against a catalog of the current
    /// collections. The catalog comes back with the plans.
    pub(in crate::query) async fn plan_statement(
        &self,
        sql: &str,
        params: &[Value],
    ) -> Result<(Vec<SqlPlan>, LiteCatalog<S>), LiteError> {
        let pin = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &pin {
            pin.check_active()?;
        }
        let metas = match crate::nodedb::collection::ddl::load_persisted_collection_metas(
            self.storage.as_ref(),
        )
        .await
        {
            Ok(metas) => metas,
            Err(error) if pin.is_some() => return Err(error),
            Err(_) => HashMap::new(),
        };
        #[cfg(feature = "array")]
        let arrays: HashMap<String, ArraySchema> = match pin.as_deref().and_then(|p| p.array()) {
            Some(published) => published.schemas(),
            None => self
                .array_state
                .lock()
                .await
                .arrays
                .iter()
                .map(|(name, state)| (name.clone(), state.schema.clone()))
                .collect(),
        };
        let catalog = LiteCatalog::new(
            Arc::clone(&self.crdt),
            Arc::clone(&self.strict),
            #[cfg(feature = "columnar")]
            Arc::clone(&self.columnar),
            metas,
        );
        #[cfg(feature = "array")]
        let catalog = catalog.with_arrays(arrays);
        let catalog = catalog
            .with_indexes(Arc::clone(&self.indexes))
            .with_crs(self.crs.snapshot())
            .with_sequences(Arc::clone(&self.sequences))
            .with_pin(pin.clone());

        let sql_params = params
            .iter()
            .map(super::catalog::value_to_param)
            .collect::<Result<Vec<nodedb_sql::ParamValue>, LiteError>>()?;

        let planned = if sql_params.is_empty() {
            nodedb_sql::plan_sql(sql, &catalog)
        } else {
            nodedb_sql::plan_sql_with_params(sql, &sql_params, &catalog)
        };
        // A statement that names a reserved collection fails with that name,
        // whatever error the planner raised after the catalog refused it.
        if let Some(collection) = catalog.take_reserved() {
            return Err(LiteError::ReservedCollection { collection });
        }
        if let Some(error) = catalog.take_snapshot_error() {
            return Err(error);
        }
        if let Some(pin) = &pin {
            for name in catalog.touched() {
                pin.check_collection(&name)?;
            }
            pin.check_active()?;
        }
        let plans = planned.map_err(LiteError::from)?;
        Ok((plans, catalog))
    }

    pub(super) async fn execute_constant_result(
        &self,
        columns: &[String],
        values: &[nodedb_sql::types::SqlValue],
    ) -> Result<QueryResult, LiteError> {
        let row = values
            .iter()
            .map(crate::query::filter_convert::sql_value_to_value)
            .collect::<Result<Vec<_>, LiteError>>()?;
        Ok(QueryResult {
            columns: columns.to_vec(),
            rows: vec![row],
            rows_affected: 0,
            command: None,
        })
    }
}

#[cfg(test)]
pub(crate) use super::engine_test_support::{
    test_engine, test_governor, test_kv_local, test_scoped_memory,
};

pub(super) fn plan_mutates_source(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Insert(_)
        | SqlPlan::KvInsert(_)
        | SqlPlan::Upsert(_)
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::Merge(_)
        | SqlPlan::TimeseriesIngest(_)
        | SqlPlan::VectorPrimaryInsert(_)
        | SqlPlan::VectorPrimaryDelete(_)
        | SqlPlan::VectorPrimaryUpdate(_)
        | SqlPlan::VectorPrimaryTruncate(_)
        | SqlPlan::CreateArray(_)
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray(_)
        | SqlPlan::InsertArray(_)
        | SqlPlan::DeleteArray(_)
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. } => true,
        SqlPlan::Join { left, right, .. }
        | SqlPlan::Intersect { left, right, .. }
        | SqlPlan::Except { left, right, .. } => {
            plan_mutates_source(left) || plan_mutates_source(right)
        }
        SqlPlan::Aggregate { input, .. } | SqlPlan::Subquery { input, .. } => {
            plan_mutates_source(input)
        }
        SqlPlan::Union { inputs, .. } => inputs.iter().any(plan_mutates_source),
        SqlPlan::LateralTopK(plan) => {
            plan_mutates_source(&plan.outer)
                || plan
                    .on_subqueries
                    .iter()
                    .any(|on| plan_mutates_source(&on.plan))
        }
        SqlPlan::LateralLoop(plan) => {
            plan_mutates_source(&plan.outer)
                || plan_mutates_source(&plan.inner)
                || plan
                    .on_subqueries
                    .iter()
                    .any(|on| plan_mutates_source(&on.plan))
        }
        SqlPlan::Cte(plan) => {
            plan.definitions
                .iter()
                .any(|(_, plan)| plan_mutates_source(plan))
                || plan_mutates_source(&plan.outer)
        }
        _ => false,
    }
}
