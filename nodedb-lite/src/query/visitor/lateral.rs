// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering for lateral SqlPlan variants:
//! LateralTopK, LateralLoop.

use std::collections::HashSet;

use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_sql::types::LateralOnSubquery;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::query::SortKey;
use nodedb_sql::types_expr::SqlExpr;
use nodedb_sql::{LateralLoopVisitArgs, LateralTopKVisitArgs};
use nodedb_types::SystemTimeScope;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::expr_convert::convert_sql_expr_qualified;
use crate::query::query_ops::lateral_columns::{InnerColumns, unpruned_scan};
use crate::query::query_ops::lateral_on::{SqlOnSubquery, on_test};
use crate::query::scan_filter_convert::encode_scan_filters;
use crate::storage::engine::StorageEngine;

use super::adapter::LiteFut;
use super::projection::join_projections;

/// Convert a SQL `SortKey` into the physical-plan [`SortKeySpec`] over the
/// inner rows. An inner column is unqualified. An outer column keeps its
/// qualifier, which the join binds to the outer row's value.
fn sort_key_to_spec(k: &SortKey) -> Result<SortKeySpec, LiteError> {
    let expr = match &k.expr {
        SqlExpr::Column { table, name } => {
            nodedb_query::expr::SqlExpr::Column(super::aggregate::row_key(table.as_deref(), name))
        }
        other => convert_sql_expr_qualified(other, &|key| Ok(key.to_string()))?,
    };
    Ok(SortKeySpec {
        expr,
        ascending: k.ascending,
        nulls_first: k.nulls_first,
    })
}

/// The ON predicate of a `JOIN LATERAL`. Its keys name merged-row fields
/// by qualifier already.
fn on_predicate(join_filters: &[Filter]) -> Result<Vec<ScanFilter>, LiteError> {
    super::join_predicate::compile(join_filters, &|key: &str| Ok(key.to_string()))
}

/// The ON subqueries of a `JOIN LATERAL`, each scalar comparison compiled
/// over the merged row as the ON predicate is.
fn on_subquery_tests(on_subqueries: &[LateralOnSubquery]) -> Result<Vec<SqlOnSubquery>, LiteError> {
    on_subqueries
        .iter()
        .map(|on| {
            Ok(SqlOnSubquery {
                plan: on.plan.clone(),
                keys: on.keys.clone(),
                test: on_test(&on.kind),
                comparisons: on_predicate(&on.filters)?,
            })
        })
        .collect()
}

// ── LateralTopK ───────────────────────────────────────────────────────────────

/// Execute `SqlPlan::LateralTopK` with the statement's lexical row bindings.
/// The SQL outer plan retains its scope through `lateral_top_k_rows`.
pub(super) fn lower_lateral_top_k<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: LateralTopKVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let LateralTopKVisitArgs {
        outer,
        outer_alias,
        inner_collection,
        inner_projection,
        inner_filters,
        inner_order_by,
        inner_limit,
        correlation_keys,
        lateral_alias,
        projection,
        join_filters,
        on_subqueries,
        left_join,
        temporal,
    } = args;
    // The inner scan reads the statement's system time. A cut on a
    // collection that keeps no history is refused by the scan.
    let inner_system_time = match temporal.system_time {
        SystemTimeScope::AllVersions => {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "LATERAL scan of '{inner_collection}' cannot read AS OF SYSTEM TIME NULL: \
                     a top-k reads one state of the collection; name a system time"
                ),
            });
        }
        scope => scope,
    };
    // Refuse a target list the lateral join cannot shape before any scan.
    join_projections(projection, "LATERAL")?;
    let outer_sql = outer.clone();
    let outer_alias_str = super::side_catalog::lateral_outer_qualifier(outer_alias, outer);
    let inner_col = inner_collection.to_string();
    let inner_columns = InnerColumns::of(inner_projection)?;
    let inner_filt_bytes = encode_scan_filters(inner_filters)?;
    let inner_ob = inner_order_by
        .iter()
        .map(sort_key_to_spec)
        .collect::<Result<Vec<_>, LiteError>>()?;
    let corr_keys = correlation_keys.to_vec();
    let lat_alias = lateral_alias.to_string();
    let projection = projection.to_vec();
    let on = on_predicate(join_filters)?;
    let on_subqueries = on_subquery_tests(on_subqueries)?;

    Ok(Box::pin(async move {
        use crate::query::query_ops::lateral_top_k::{LateralTopKSqlSpec, lateral_top_k_rows};
        let bindings = context.rows.clone();
        let rows = lateral_top_k_rows(
            engine,
            context,
            &outer_sql,
            LateralTopKSqlSpec {
                outer_alias: &outer_alias_str,
                inner_collection: &inner_col,
                inner_filters: &inner_filt_bytes,
                inner_order_by: &inner_ob,
                inner_limit,
                correlation_keys: &corr_keys,
                lateral_alias: &lat_alias,
                inner_columns: inner_columns.as_ref(),
                join_filters: &on,
                on_subqueries: &on_subqueries,
                left_join,
            },
            inner_system_time,
        )
        .await?;
        let outer =
            super::side_catalog::side_declared(engine, &bindings, &outer_sql, &rows.outer_columns)
                .await?;
        let inner = super::side_catalog::collection_declared(
            engine,
            &bindings,
            &inner_col,
            &rows.inner_columns,
        )
        .await?;
        super::lateral_star::shape(
            rows,
            &projection,
            super::lateral_star::LateralSides {
                outer_alias: &outer_alias_str,
                lateral_alias: &lat_alias,
                outer,
                inner_list: inner_columns.as_ref(),
                inner,
            },
        )
    }))
}

// ── LateralLoop ───────────────────────────────────────────────────────────────

/// Execute `SqlPlan::LateralLoop` with the statement's lexical row bindings.
///
/// The inner scan's SELECT list names the lateral relation's columns. The
/// scan runs without it, so every correlation field resolves, and the list
/// then narrows each matched row.
pub(super) fn lower_lateral_loop<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: LateralLoopVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let LateralLoopVisitArgs {
        outer,
        outer_alias,
        inner,
        correlation_predicates,
        lateral_alias,
        projection,
        outer_row_cap,
        join_filters,
        on_subqueries,
        left_join,
    } = args;
    join_projections(projection, "LATERAL")?;
    let outer_sql = outer.clone();
    // The inner sort and limit apply to each outer row's matches, so the
    // inner plan runs without them.
    let mut unsorted = inner.clone();
    let (inner_order_by, inner_limit) = match &mut unsorted {
        SqlPlan::Scan {
            sort_keys, limit, ..
        } => (
            std::mem::take(sort_keys)
                .iter()
                .map(sort_key_to_spec)
                .collect::<Result<Vec<_>, _>>()?,
            limit.take().unwrap_or(usize::MAX),
        ),
        _ => (Vec::new(), usize::MAX),
    };
    let (mut inner_sql, inner_columns) = match unpruned_scan(&unsorted)? {
        Some((plan, columns)) => (plan, Some(columns)),
        None => (unsorted, None),
    };
    // The inner WHERE can read the outer row, so it runs over each merged
    // row. A column an outer qualifier names keeps its key. Every other
    // column, such as one the inner alias names, resolves under the
    // lateral alias.
    let SqlPlan::Scan { filters, .. } = &mut inner_sql else {
        return Err(LiteError::Unsupported {
            detail: "LATERAL nested loop over an inner plan that is not a collection scan".into(),
        });
    };
    let outer_alias_str = super::side_catalog::lateral_outer_qualifier(outer_alias, outer);
    // A merged outer row, such as a join's, keys each field by the
    // qualifier of the relation it comes from.
    let mut outer_qualifiers = HashSet::new();
    if outer_alias_str.is_empty() {
        super::side_catalog::merged_qualifiers(outer, &mut outer_qualifiers);
    } else {
        outer_qualifiers.insert(outer_alias_str.clone());
    }
    let lat_alias = lateral_alias.to_string();
    let resolve = |key: &str| -> Result<String, LiteError> {
        Ok(match key.split_once('.') {
            Some((table, _)) if outer_qualifiers.contains(table) => key.to_string(),
            Some((_, name)) => format!("{lat_alias}.{name}"),
            None => format!("{lat_alias}.{key}"),
        })
    };
    let residual = super::join_predicate::compile(&std::mem::take(filters), &resolve)?;
    let corr_preds = correlation_predicates.to_vec();
    let projection = projection.to_vec();
    let on = on_predicate(join_filters)?;
    let on_subqueries = on_subquery_tests(on_subqueries)?;

    Ok(Box::pin(async move {
        use crate::query::query_ops::lateral_loop::{LateralLoopSqlSpec, lateral_loop_rows};
        let bindings = context.rows.clone();
        let rows = lateral_loop_rows(
            engine,
            context,
            &outer_sql,
            LateralLoopSqlSpec {
                outer_alias: &outer_alias_str,
                inner_sql: &inner_sql,
                correlation_predicates: &corr_preds,
                residual: &residual,
                inner_order_by: &inner_order_by,
                inner_limit,
                lateral_alias: &lat_alias,
                inner_columns: inner_columns.as_ref(),
                join_filters: &on,
                on_subqueries: &on_subqueries,
                left_join,
                outer_row_cap,
            },
        )
        .await?;
        let outer =
            super::side_catalog::side_declared(engine, &bindings, &outer_sql, &rows.outer_columns)
                .await?;
        let inner =
            super::side_catalog::side_declared(engine, &bindings, &inner_sql, &rows.inner_columns)
                .await?;
        super::lateral_star::shape(
            rows,
            &projection,
            super::lateral_star::LateralSides {
                outer_alias: &outer_alias_str,
                lateral_alias: &lat_alias,
                outer,
                inner_list: inner_columns.as_ref(),
                inner,
            },
        )
    }))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_sql::types::SqlPlan;
    use nodedb_sql::types::query::EngineType;
    use nodedb_sql::{LateralLoopVisitArgs, LateralTopKVisitArgs};

    use crate::PagedbStorageMem;
    use crate::query::engine::{LiteQueryEngine, LiteQueryEngineParams};

    async fn make_engine() -> LiteQueryEngine<PagedbStorageMem> {
        use std::sync::Mutex;
        let storage = Arc::new(
            PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
        );
        let crdt = Arc::new(Mutex::new(
            crate::engine::crdt::CrdtEngine::new(1).expect("crdt"),
        ));
        let governor = crate::query::engine::test_governor();
        let strict = Arc::new(crate::engine::strict::StrictEngine::new(Arc::clone(
            &storage,
        )));
        let columnar = Arc::new(crate::engine::columnar::ColumnarEngine::new(
            Arc::clone(&storage),
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        ));
        let htap = Arc::new(crate::engine::htap::HtapBridge::new());
        let timeseries = Arc::new(Mutex::new(
            crate::engine::timeseries::engine::TimeseriesEngine::new(),
        ));
        let vector_state = Arc::new(crate::engine::vector::VectorState::new(
            Arc::clone(&storage),
            100,
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
        ));
        let array_state = Arc::new(tokio::sync::Mutex::new(
            crate::engine::array::engine::ArrayEngineState::open(&storage)
                .await
                .expect("array"),
        ));
        let fts_state = Arc::new(crate::engine::fts::FtsState::new(Arc::clone(&governor)));
        let spatial = Arc::new(Mutex::new(
            crate::engine::spatial::SpatialIndexManager::new(
                crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Spatial),
            ),
        ));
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
            sparse_state: Arc::new(crate::engine::sparse_vector::SparseVectorState::new()),
            spatial,
            csr: Arc::new(Mutex::new(std::collections::HashMap::new())),
            governor,
            kv_local: crate::query::engine::test_kv_local(),
        })
    }

    fn scan_plan(collection: &str) -> SqlPlan {
        SqlPlan::Scan {
            collection: collection.to_string(),
            alias: None,
            engine: EngineType::DocumentSchemaless,
            filters: vec![],
            projection: vec![],
            sort_keys: vec![],
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: vec![],
            temporal: nodedb_sql::temporal::TemporalScope::default(),
        }
    }

    #[tokio::test]
    async fn test_lateral_top_k_lower() {
        let engine = make_engine().await;
        let outer = scan_plan("users");
        let result = super::lower_lateral_top_k(
            &engine,
            crate::query::statement_rows::ExecutionContext::default(),
            LateralTopKVisitArgs {
                outer: &outer,
                outer_alias: Some("u"),
                inner_collection: "orders",
                inner_projection: &[],
                inner_filters: &[],
                inner_order_by: &[],
                inner_limit: 3,
                correlation_keys: &[("id".to_string(), "user_id".to_string())],
                lateral_alias: "o",
                projection: &[],
                join_filters: &[],
                on_subqueries: &[],
                left_join: false,
                temporal: nodedb_sql::temporal::TemporalScope::default(),
            },
        );
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_lateral_loop_lower() {
        let engine = make_engine().await;
        let outer = scan_plan("departments");
        let inner = scan_plan("employees");
        let result = super::lower_lateral_loop(
            &engine,
            crate::query::statement_rows::ExecutionContext::default(),
            LateralLoopVisitArgs {
                outer: &outer,
                outer_alias: Some("d"),
                inner: &inner,
                correlation_predicates: &[("id".to_string(), "dept_id".to_string())],
                lateral_alias: "e",
                projection: &[],
                outer_row_cap: 1000,
                join_filters: &[],
                on_subqueries: &[],
                left_join: false,
            },
        );
        assert!(result.is_ok());
    }
}
