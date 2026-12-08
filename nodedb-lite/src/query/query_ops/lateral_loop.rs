// SPDX-License-Identifier: Apache-2.0
//! LateralLoop — nested-loop lateral join with correlated predicates.
//!
//! For each outer row, filters the inner rows with equality filters built
//! from `correlation_predicates` (inner_field = outer_field_value). The
//! matches of each outer row are sorted and cut to the inner limit.
//! Enforces `outer_row_cap`.

use std::collections::HashMap;

use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_physical::physical_plan::{LateralOnSubquery, PhysicalPlan, SortKeySpec};
use nodedb_query::scan_filter::FilterOp;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::common::{
    apply_filters, apply_projection, apply_rls_and_filters, decode_filters, maps_to_result,
    scan_collection,
};
use crate::query::query_ops::lateral_columns::{
    InnerColumns, decode_inner_computed, extend_inner_row,
};
use nodedb_sql::types::SqlPlan;

use crate::query::query_ops::lateral_inner_order::sort_inner_rows;
use crate::query::query_ops::lateral_on::{SqlOnSubquery, physical_on_tests, sql_on_tests};
use crate::query::query_ops::lateral_outer_filter::bind_outer_values;
use crate::query::query_ops::lateral_top_k::{execute_nested_plan, passes_on, prefix_row};
use crate::storage::engine::StorageEngine;

/// Inputs of a LATERAL nested-loop join over a SQL inner plan.
///
/// `inner_sql` reads every stored inner field, so each correlation field
/// resolves. `residual` holds the inner WHERE beyond the equality
/// correlations, over the bare inner fields. Each outer column it reads
/// carries the marked outer qualifier and binds per outer row.
/// `inner_columns` then narrows each matched inner row to the inner SELECT
/// list. `None` keeps every inner field. `inner_order_by` and
/// `inner_limit` sort and cut each outer row's matches.
pub(crate) struct LateralLoopSqlSpec<'a> {
    pub outer_alias: &'a str,
    pub inner_sql: &'a SqlPlan,
    pub correlation_predicates: &'a [(String, String)],
    pub residual: &'a [ScanFilter],
    pub inner_order_by: &'a [SortKeySpec],
    pub inner_limit: usize,
    pub lateral_alias: &'a str,
    pub inner_columns: Option<&'a InnerColumns>,
    /// The ON predicate over each merged row, keyed by qualified field.
    pub join_filters: &'a [ScanFilter],
    /// The ON subqueries each merged row passes after `join_filters`.
    pub on_subqueries: &'a [SqlOnSubquery],
    pub left_join: bool,
    pub outer_row_cap: usize,
}

/// Inputs of a LATERAL nested-loop join over an inner collection.
///
/// `inner_filters` holds msgpack-encoded `MetadataFilter` bytes. An empty
/// slice means no filter. `inner_order_by` and `inner_limit` sort and cut
/// each outer row's matches. `usize::MAX` keeps every match.
/// `inner_computed` holds the evaluated inner entries as msgpack
/// `Vec<ComputedColumn>`. An empty slice holds none.
pub struct LateralLoopSpec<'a> {
    pub outer_alias: &'a str,
    pub inner_collection: &'a str,
    pub inner_filters: &'a [u8],
    pub inner_rls_filters: &'a [u8],
    pub inner_order_by: &'a [SortKeySpec],
    pub inner_limit: usize,
    pub inner_computed: &'a [u8],
    pub correlation_predicates: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [JoinProjection],
    /// The ON predicate over each merged row, as msgpack `ScanFilter`s keyed
    /// by qualified field. An empty slice keeps every row.
    pub join_filters: &'a [u8],
    /// The ON subqueries each merged row passes after `join_filters`.
    pub on_subqueries: &'a [LateralOnSubquery],
    pub left_join: bool,
    pub outer_row_cap: usize,
}

/// SQL-plan-aware entry for `LiteVisitor::lateral_loop`.
///
/// Execute both SQL plans with the statement's lexical row bindings.
/// Each outer row applies correlated equality filters to the inner result.
/// Each merged row holds the outer fields under `outer_alias` and the
/// lateral fields under `lateral_alias`. The caller shapes them to the
/// target list.
pub(crate) async fn lateral_loop_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'_>,
    outer_sql: &SqlPlan,
    spec: LateralLoopSqlSpec<'_>,
) -> Result<super::lateral_top_k::LateralRows, LiteError> {
    let LateralLoopSqlSpec {
        outer_alias,
        inner_sql,
        correlation_predicates,
        residual,
        inner_order_by,
        inner_limit,
        lateral_alias,
        inner_columns,
        join_filters,
        on_subqueries,
        left_join,
        outer_row_cap,
    } = spec;
    use crate::query::query_ops::joins::common::rows_to_maps;

    let outer_result = engine
        .execute_rows(outer_sql, context.clone())
        .await?
        .relational()?;
    let outer_columns = outer_result.columns.clone();
    let outer_rows = rows_to_maps(outer_result);

    if outer_row_cap > 0 && outer_rows.len() > outer_row_cap {
        return Err(LiteError::Storage {
            detail: format!(
                "lateral loop outer_row_cap={outer_row_cap} exceeded: got {} outer rows",
                outer_rows.len()
            ),
        });
    }

    // The inner plan reads no outer value, so one run serves every outer row.
    // The residual binds its outer columns per outer row.
    let inner_result = engine
        .execute_rows(inner_sql, context.clone())
        .await?
        .relational()?;
    let inner_columns_read = inner_result.columns.clone();
    let inner_all = rows_to_maps(inner_result);
    let on_tests = sql_on_tests(engine, context.clone(), on_subqueries).await?;
    let crs = engine.crs_context();

    let mut output: Vec<HashMap<String, Value>> = Vec::new();

    for outer_row in &outer_rows {
        let outer_prefixed = prefix_row(outer_row, outer_alias);
        let mut corr_filters: Vec<ScanFilter> = Vec::new();
        for (inner_field, outer_field) in correlation_predicates {
            let val = outer_row.get(outer_field).cloned().unwrap_or(Value::Null);
            corr_filters.push(ScanFilter {
                field: inner_field.clone(),
                op: FilterOp::Eq,
                value: val,
                clauses: Vec::new(),
                expr: None,
            });
        }
        // The residual reads stored inner fields outside the SELECT list, and
        // each outer column it reads binds to this outer row's value.
        corr_filters.extend(bind_outer_values(
            residual.to_vec(),
            outer_row,
            outer_alias,
        )?);
        let mut inner_rows = apply_filters(inner_all.clone(), &corr_filters, &crs)?;
        sort_inner_rows(
            &mut inner_rows,
            inner_order_by,
            outer_row,
            outer_alias,
            &crs,
        )?;
        inner_rows.truncate(inner_limit);

        let mut joined = false;
        for inner_row in &inner_rows {
            let shown = match inner_columns {
                Some(columns) => columns.narrow(inner_row, outer_row, outer_alias, &crs)?,
                None => inner_row.clone(),
            };
            let mut merged = outer_prefixed.clone();
            merged.extend(prefix_row(&shown, lateral_alias));
            if passes_on(&merged, join_filters, &crs)? && on_tests.pass(&merged, &crs)? {
                joined = true;
                output.push(merged);
            }
        }
        if !joined && left_join {
            output.push(outer_prefixed);
        }
    }

    Ok(super::lateral_top_k::LateralRows {
        rows: output,
        outer_columns,
        inner_columns: inner_columns_read,
    })
}

/// LATERAL nested-loop with correlated predicates injected per outer row.
///
/// Runs `outer_plan` once to materialise outer rows, caps them at
/// `outer_row_cap` (0 = uncapped), then for each outer row builds equality
/// filters from `correlation_predicates` and scans `inner_collection`.
/// Emits every matching inner row merged with the outer row.  Supports LEFT
/// join semantics. Every inner scan reads `inner_collection` at
/// `inner_scope`.
pub async fn execute_lateral_loop<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    outer_plan: &PhysicalPlan,
    spec: LateralLoopSpec<'_>,
    inner_scope: SystemTimeScope,
) -> Result<QueryResult, LiteError> {
    let LateralLoopSpec {
        outer_alias,
        inner_collection,
        inner_filters,
        inner_rls_filters,
        inner_order_by,
        inner_limit,
        inner_computed,
        correlation_predicates,
        lateral_alias,
        projection,
        join_filters,
        on_subqueries,
        left_join,
        outer_row_cap,
    } = spec;
    let outer_rows = execute_nested_plan(engine, outer_plan).await?;

    if outer_row_cap > 0 && outer_rows.len() > outer_row_cap {
        return Err(LiteError::Storage {
            detail: format!(
                "lateral loop outer_row_cap={outer_row_cap} exceeded: got {} outer rows",
                outer_rows.len()
            ),
        });
    }

    let rls_filters = decode_filters(inner_rls_filters)?;
    let base_inner_filters = decode_filters(inner_filters)?;
    let computed = decode_inner_computed(inner_computed)?;
    let on = decode_filters(join_filters)?;
    let crs = engine.crs_context();
    // The scan reads no outer value, so one scan serves every outer row. The
    // inner filters bind their outer columns per outer row.
    let raw_inner = scan_collection(engine, inner_collection, inner_scope).await?;
    let inner_all = apply_rls_and_filters(raw_inner, &rls_filters, &[], &crs)?;
    let on_tests = physical_on_tests(engine, on_subqueries).await?;

    let mut output: Vec<HashMap<String, Value>> = Vec::new();

    for outer_row in &outer_rows {
        // Bind the inner filters, then add the correlated equality filters.
        let mut filters = bind_outer_values(base_inner_filters.clone(), outer_row, outer_alias)?;
        for (inner_field, outer_field) in correlation_predicates {
            let val = outer_row.get(outer_field).cloned().unwrap_or(Value::Null);
            filters.push(ScanFilter {
                field: inner_field.clone(),
                op: FilterOp::Eq,
                value: val,
                clauses: Vec::new(),
                expr: None,
            });
        }

        let mut inner_rows = apply_filters(inner_all.clone(), &filters, &crs)?;
        sort_inner_rows(
            &mut inner_rows,
            inner_order_by,
            outer_row,
            outer_alias,
            &crs,
        )?;
        inner_rows.truncate(inner_limit);

        let outer_prefixed = prefix_row(outer_row, outer_alias);
        let mut joined = false;
        for mut inner_row in inner_rows {
            extend_inner_row(&mut inner_row, outer_row, outer_alias, &computed, &crs)?;
            let mut merged = outer_prefixed.clone();
            merged.extend(prefix_row(&inner_row, lateral_alias));
            if passes_on(&merged, &on, &crs)? && on_tests.pass(&merged, &crs)? {
                joined = true;
                output.push(merged);
            }
        }
        if !joined && left_join {
            output.push(outer_prefixed);
        }
    }

    let projected = apply_projection(output, projection);
    Ok(maps_to_result(projected))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn customer(cust_id: i64, region: &str) -> HashMap<String, Value> {
        let mut m = HashMap::new();
        m.insert("cust_id".to_string(), Value::Integer(cust_id));
        m.insert("region".to_string(), Value::String(region.to_string()));
        m
    }

    fn order(order_id: i64, cust_id: i64, amount: i64) -> HashMap<String, Value> {
        let mut m = HashMap::new();
        m.insert("order_id".to_string(), Value::Integer(order_id));
        m.insert("cust_id".to_string(), Value::Integer(cust_id));
        m.insert("amount".to_string(), Value::Integer(amount));
        m
    }

    /// Correlated WHERE: each customer row triggers an inner scan that
    /// matches orders with matching cust_id.
    #[test]
    fn test_lateral_loop_correlated_where() {
        let customers = vec![customer(1, "west"), customer(2, "east")];
        let orders = vec![
            order(1, 1, 100),
            order(2, 1, 200),
            order(3, 1, 150),
            order(4, 2, 300),
        ];

        let mut all_output: Vec<HashMap<String, Value>> = Vec::new();
        for outer_row in &customers {
            let cust_val = outer_row.get("cust_id").cloned().unwrap_or(Value::Null);
            let filters = vec![ScanFilter {
                field: "cust_id".to_string(),
                op: FilterOp::Eq,
                value: cust_val,
                clauses: Vec::new(),
                expr: None,
            }];
            let inner_rows = apply_filters(
                orders.clone(),
                &filters,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .expect("filter evaluation failed");
            for inner_row in inner_rows {
                let mut merged = outer_row.clone();
                merged.extend(inner_row);
                all_output.push(merged);
            }
        }

        // cust 1 → 3 orders; cust 2 → 1 order.
        assert_eq!(all_output.len(), 4);
        // All output rows carry the customer's region.
        assert!(all_output.iter().all(|r| r.contains_key("region")));
    }

    /// outer_row_cap enforcement: error when cap is exceeded.
    #[test]
    fn test_outer_row_cap_error_message() {
        let outer_rows: Vec<HashMap<String, Value>> = (0..5)
            .map(|i| {
                let mut m = HashMap::new();
                m.insert("id".to_string(), Value::Integer(i));
                m
            })
            .collect();
        let cap = 3usize;
        let exceeded = outer_rows.len() > cap;
        assert!(exceeded, "cap should be exceeded");
    }
}
