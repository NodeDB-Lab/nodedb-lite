//! Lite query engine: SQL via nodedb-sql over local engines.
//!
//! Parses SQL with nodedb-sql, then executes against CRDT, strict,
//! and columnar engines directly — no DataFusion dependency.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_array::schema::ArraySchema;
use nodedb_crs::CrsContext;
use nodedb_mem::MemoryGovernor;
use nodedb_sql::types::*;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::crs::CrsCatalog;
use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::graph::index::CsrIndex;
use crate::engine::htap::HtapBridge;
use crate::engine::sparse_vector::SparseVectorState;
use crate::engine::spatial::SpatialIndexManager;
use crate::engine::strict::StrictEngine;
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
    pub(in crate::query) columnar: Arc<ColumnarEngine<S>>,
    pub(in crate::query) htap: Arc<HtapBridge>,
    pub(in crate::query) storage: Arc<S>,
    pub(in crate::query) timeseries:
        Arc<Mutex<crate::engine::timeseries::engine::TimeseriesEngine>>,
    pub(crate) vector_state: Arc<VectorState<S>>,
    pub(crate) array_state: Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    pub(crate) fts_state: Arc<FtsState>,
    /// Sparse-vector inverted index state, shared with the owning `NodeDbLite`.
    pub(crate) sparse_state: Arc<SparseVectorState>,
    pub(in crate::query) spatial: Arc<Mutex<SpatialIndexManager>>,
    pub(crate) cancellation: CancellationRegistry,
    /// Per-collection CSR graph indices shared with the owning NodeDbLite.
    pub(crate) csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
    /// The edge write gates of `csr`. The owning `NodeDbLite` graph API
    /// takes these gates too, so an API edge unit and a SQL edge unit on
    /// one collection never interleave.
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
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) array_outbound: Option<Arc<crate::sync::array::ArrayOutbound<S>>>,
}

/// Construction fields for [`LiteQueryEngine::new`].
pub struct LiteQueryEngineParams<S: StorageEngine> {
    pub crdt: Arc<Mutex<CrdtEngine>>,
    pub strict: Arc<StrictEngine<S>>,
    pub columnar: Arc<ColumnarEngine<S>>,
    pub htap: Arc<HtapBridge>,
    pub storage: Arc<S>,
    pub timeseries: Arc<Mutex<crate::engine::timeseries::engine::TimeseriesEngine>>,
    pub vector_state: Arc<VectorState<S>>,
    pub array_state: Arc<tokio::sync::Mutex<crate::engine::array::engine::ArrayEngineState>>,
    pub fts_state: Arc<FtsState>,
    pub sparse_state: Arc<SparseVectorState>,
    pub spatial: Arc<Mutex<SpatialIndexManager>>,
    pub csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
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
        params
            .vector_state
            .set_strict_engine(Arc::clone(&params.strict));
        Self {
            _source_owner: params.fts_state.commits.owner(),
            crdt: params.crdt,
            strict: params.strict,
            columnar: params.columnar,
            htap: params.htap,
            storage: params.storage,
            timeseries: params.timeseries,
            vector_state: params.vector_state,
            array_state: params.array_state,
            fts_state: params.fts_state,
            sparse_state: params.sparse_state,
            spatial: params.spatial,
            cancellation: CancellationRegistry::new(),
            csr: params.csr,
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
            #[cfg(not(target_arch = "wasm32"))]
            spatial_outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
            kv_outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
            timeseries_outbound: None,
            #[cfg(not(target_arch = "wasm32"))]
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
    #[cfg(not(target_arch = "wasm32"))]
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
        if let Some(result) = self.try_handle_ddl(sql).await {
            return result;
        }
        let (plans, _) = self.plan_statement(sql, params).await?;

        // One statement can plan to several units: `TRUNCATE a, b` yields one
        // plan per collection. Every unit runs; the last result is the answer.
        let mut result = QueryResult::empty();
        for plan in &plans {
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
        let metas =
            crate::nodedb::collection::ddl::load_persisted_collection_metas(self.storage.as_ref())
                .await
                .unwrap_or_default();
        let arrays: HashMap<String, ArraySchema> = self
            .array_state
            .lock()
            .await
            .arrays
            .iter()
            .map(|(name, state)| (name.clone(), state.schema.clone()))
            .collect();
        let catalog = LiteCatalog::new(
            Arc::clone(&self.crdt),
            Arc::clone(&self.strict),
            Arc::clone(&self.columnar),
            metas,
        )
        .with_arrays(arrays)
        .with_indexes(Arc::clone(&self.indexes))
        .with_crs(self.crs.snapshot())
        .with_sequences(Arc::clone(&self.sequences));

        let sql_params = params
            .iter()
            .map(value_to_param)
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

/// The `nodedb_sql::ParamValue` a bound `Value` takes for AST-level binding
/// in `plan_sql_with_params`. Every typed value keeps its type: a UUID binds
/// as `UUID '...'`, a decimal stays exact, an instant keeps its kind.
///
/// A value no SQL parameter spells (a geometry, vector, set, range, record
/// or array cell) is a `BadRequest`, never a silent NULL. A UUID that is not
/// UUID text is an invalid text representation.
fn value_to_param(v: &Value) -> Result<nodedb_sql::ParamValue, LiteError> {
    use nodedb_sql::ParamValue;
    if let Some(typed) = ParamValue::typed_from_value(v) {
        return Ok(typed);
    }
    match v {
        Value::Null => Ok(ParamValue::Null),
        Value::Bool(b) => Ok(ParamValue::Bool(*b)),
        Value::Integer(n) => Ok(ParamValue::Int64(*n)),
        Value::Float(f) => Ok(ParamValue::Float64(*f)),
        Value::String(s) | Value::Ulid(s) | Value::Regex(s) => Ok(ParamValue::Text(s.clone())),
        Value::Uuid(u) => Err(LiteError::InvalidTextRepresentation {
            detail: format!("invalid input syntax for type uuid: \"{u}\""),
        }),
        Value::Array(items) => Ok(ParamValue::Array(
            items
                .iter()
                .map(value_to_param)
                .collect::<Result<_, LiteError>>()?,
        )),
        Value::Object(fields) => {
            let mut fields: Vec<(&String, &Value)> = fields.iter().collect();
            fields.sort_unstable_by(|a, b| a.0.cmp(b.0));
            Ok(ParamValue::Object(
                fields
                    .into_iter()
                    .map(|(name, value)| Ok((name.clone(), value_to_param(value)?)))
                    .collect::<Result<_, LiteError>>()?,
            ))
        }
        other => Err(LiteError::BadRequest {
            detail: format!(
                "a {} value does not bind as a SQL parameter",
                other.type_name()
            ),
        }),
    }
}

/// Build a real governor for tests, with a ceiling covering every engine's limit.
///
/// `nodedb_mem` requires `global_ceiling >= sum(engine_limits)`, so the
/// per-engine limit is `usize::MAX / EngineId::ALL.len()` to avoid overflow.
#[cfg(test)]
pub(crate) fn test_governor() -> Arc<nodedb_mem::MemoryGovernor> {
    let per_engine = usize::MAX / nodedb_mem::EngineId::ALL.len();
    Arc::new(
        nodedb_mem::MemoryGovernor::new(nodedb_mem::GovernorConfig {
            global_ceiling: per_engine * nodedb_mem::EngineId::ALL.len(),
            engine_limits: nodedb_mem::EngineLimits::uniform(per_engine),
        })
        .expect("test governor"),
    )
}

/// Build a `ScopedMemory` handle from a test governor for `engine`.
#[cfg(test)]
pub(crate) fn test_scoped_memory(
    governor: &Arc<nodedb_mem::MemoryGovernor>,
    engine: nodedb_mem::EngineId,
) -> nodedb_mem::ScopedMemory {
    nodedb_mem::ScopedMemory::new(
        Arc::clone(governor),
        nodedb_types::DatabaseId::DEFAULT,
        nodedb_types::TenantId::new(0),
        engine,
    )
}

/// Build an in-memory `LiteQueryEngine` with every engine state wired up.
#[cfg(test)]
pub(crate) async fn test_engine() -> LiteQueryEngine<crate::PagedbStorageMem> {
    use crate::engine::array::engine::ArrayEngineState;
    use crate::engine::spatial::SpatialIndexManager;

    let storage = Arc::new(
        crate::PagedbStorageMem::open_in_memory()
            .await
            .expect("in-memory pagedb"),
    );
    let crdt = Arc::new(Mutex::new(CrdtEngine::new(1).expect("crdt")));
    let governor = test_governor();
    let strict = Arc::new(StrictEngine::new(Arc::clone(&storage)));
    let fts_state = Arc::new(FtsState::new(Arc::clone(&governor)));
    let columnar = Arc::new(ColumnarEngine::new_with_commits(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        Arc::clone(&fts_state.commits),
    ));
    let htap = Arc::new(HtapBridge::new());
    let timeseries = Arc::new(Mutex::new(
        crate::engine::timeseries::engine::TimeseriesEngine::new(),
    ));
    let vector_state = Arc::new(VectorState::new(
        Arc::clone(&storage),
        100,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
    ));
    let array_state = Arc::new(tokio::sync::Mutex::new(
        ArrayEngineState::open(&storage).await.expect("array"),
    ));
    let spatial = Arc::new(Mutex::new(SpatialIndexManager::new(test_scoped_memory(
        &governor,
        nodedb_mem::EngineId::Spatial,
    ))));
    LiteQueryEngine::new(LiteQueryEngineParams {
        crdt,
        strict,
        columnar,
        htap,
        storage,
        timeseries,
        vector_state,
        array_state,
        fts_state,
        sparse_state: Arc::new(SparseVectorState::new()),
        spatial,
        csr: Arc::new(Mutex::new(HashMap::new())),
        governor,
        kv_local: test_kv_local(),
    })
}

/// A KV write buffer and cache for engines built outside `NodeDbLite`.
#[cfg(test)]
pub(crate) fn test_kv_local() -> Arc<KvLocalState> {
    Arc::new(KvLocalState::new(
        std::num::NonZeroUsize::new(64).expect("non-zero"),
    ))
}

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
