// SPDX-License-Identifier: Apache-2.0
//! LateralTopK — correlated top-K scan: for each outer row, scan an inner
//! collection with equality filters derived from the outer row, sort, and
//! keep the top `inner_limit` results.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_physical::physical_plan::query::JoinProjection;
use nodedb_physical::physical_plan::{LateralOnSubquery, PhysicalPlan};
use nodedb_query::scan_filter::FilterOp;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::document_ops::is_strict;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::query::query_ops::joins::common::{
    apply_filters, apply_projection, decode_filters, maps_to_result, merge_rows, rows_to_maps,
    scan_collection_with_columns,
};
use crate::query::query_ops::lateral_columns::{
    InnerColumns, decode_inner_computed, extend_inner_row,
};
use crate::query::query_ops::lateral_inner_order::sort_inner_rows;
use crate::query::query_ops::lateral_on::{SqlOnSubquery, physical_on_tests, sql_on_tests};
use nodedb_sql::types::SqlPlan;

use crate::storage::engine::StorageEngine;

/// Inputs of a LATERAL top-K scan, shared by the physical-plan and SQL-plan
/// entry points.
///
/// `inner_filters` holds msgpack-encoded `MetadataFilter` bytes. An empty
/// slice means no filter. `inner_computed` holds the evaluated inner
/// entries as msgpack `Vec<ComputedColumn>`. An empty slice holds none.
pub struct LateralTopKSpec<'a> {
    pub outer_alias: &'a str,
    pub inner_collection: &'a str,
    pub inner_filters: &'a [u8],
    pub inner_order_by: &'a [SortKeySpec],
    pub inner_limit: usize,
    pub inner_computed: &'a [u8],
    pub correlation_keys: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub projection: &'a [JoinProjection],
    /// The ON predicate over each merged row, as msgpack `ScanFilter`s keyed
    /// by qualified field. An empty slice keeps every row.
    pub join_filters: &'a [u8],
    /// The ON subqueries each merged row passes after `join_filters`.
    pub on_subqueries: &'a [LateralOnSubquery],
    pub left_join: bool,
}

/// Inputs of a LATERAL top-K scan under a SQL outer plan.
///
/// `inner_filters` holds msgpack-encoded `MetadataFilter` bytes. An empty
/// slice means no filter. `inner_columns` narrows each matched inner row to
/// the inner SELECT list. `None` keeps every inner field.
pub(crate) struct LateralTopKSqlSpec<'a> {
    pub outer_alias: &'a str,
    pub inner_collection: &'a str,
    pub inner_filters: &'a [u8],
    pub inner_order_by: &'a [SortKeySpec],
    pub inner_limit: usize,
    pub correlation_keys: &'a [(String, String)],
    pub lateral_alias: &'a str,
    pub inner_columns: Option<&'a InnerColumns>,
    /// The ON predicate over each merged row, keyed by qualified field.
    pub join_filters: &'a [ScanFilter],
    /// The ON subqueries each merged row passes after `join_filters`.
    pub on_subqueries: &'a [SqlOnSubquery],
    pub left_join: bool,
}

/// The merged rows of a LATERAL join under a SQL outer plan, with the
/// column order each side's read returns.
pub(crate) struct LateralRows {
    pub rows: Vec<HashMap<String, Value>>,
    /// The outer read's columns, unqualified, in its order.
    pub outer_columns: Vec<String>,
    /// The inner read's columns, unqualified, in its order.
    pub inner_columns: Vec<String>,
}

/// SQL-plan-aware entry for `LiteVisitor::lateral_top_k`.
///
/// Execute `outer_sql` with the statement's lexical row bindings.
/// Rank each outer row's matches among inner rows visible at `inner_system_time`.
/// The outer plan carries its own time scope. Each merged row holds the
/// outer fields under `outer_alias` and the lateral fields under
/// `lateral_alias`. The caller shapes them to the target list.
pub(crate) async fn lateral_top_k_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'_>,
    outer_sql: &SqlPlan,
    spec: LateralTopKSqlSpec<'_>,
    inner_system_time: SystemTimeScope,
) -> Result<LateralRows, LiteError> {
    let LateralTopKSqlSpec {
        outer_alias,
        inner_collection,
        inner_filters,
        inner_order_by,
        inner_limit,
        correlation_keys,
        lateral_alias,
        inner_columns,
        join_filters,
        on_subqueries,
        left_join,
    } = spec;
    let outer_result = engine
        .execute_rows(outer_sql, context.clone())
        .await?
        .relational()?;
    let outer_columns = outer_result.columns.clone();
    let outer_rows = rows_to_maps(outer_result);
    let base_inner_filters = decode_filters(inner_filters)?;
    let effective_limit = if inner_limit == 0 {
        usize::MAX
    } else {
        inner_limit
    };
    let (inner_columns_read, inner_rows) = if let Some(rows) = context.rows.get(inner_collection) {
        if !inner_system_time.is_current() {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "materialized LATERAL relation '{inner_collection}' has no stored time scope"
                ),
            });
        }
        (rows.columns.clone(), rows_to_maps((*rows).clone()))
    } else {
        inner_rows_at(engine, inner_collection, inner_system_time).await?
    };
    let on_tests = sql_on_tests(engine, context.clone(), on_subqueries).await?;
    let crs = engine.crs_context();

    let mut output: Vec<HashMap<String, Value>> = Vec::new();

    for outer_row in &outer_rows {
        let prefixed = prefix_row(outer_row, outer_alias);
        let mut corr_filters = base_inner_filters.clone();
        for (outer_col, inner_col) in correlation_keys {
            let val = outer_row.get(outer_col).cloned().unwrap_or(Value::Null);
            corr_filters.push(ScanFilter {
                field: inner_col.clone(),
                op: FilterOp::Eq,
                value: val,
                clauses: Vec::new(),
                expr: None,
            });
        }
        let mut matched = apply_filters(inner_rows.clone(), &corr_filters, &crs)?;
        sort_inner_rows(&mut matched, inner_order_by, outer_row, outer_alias, &crs)?;
        matched.truncate(effective_limit);
        let mut joined = false;
        for inner_row in matched {
            let shown = match inner_columns {
                Some(columns) => columns.narrow(&inner_row, outer_row, outer_alias, &crs)?,
                None => inner_row,
            };
            let merged = merge_rows(&prefixed, &prefix_row(&shown, lateral_alias), None);
            if passes_on(&merged, join_filters, &crs)? && on_tests.pass(&merged, &crs)? {
                joined = true;
                output.push(merged);
            }
        }
        if !joined && left_join {
            output.push(prefixed);
        }
    }

    Ok(LateralRows {
        rows: output,
        outer_columns,
        inner_columns: inner_columns_read,
    })
}

/// The columns and rows of `collection` visible at `scope`, each row a
/// column map. A schemaless document's `data` body becomes its fields
/// beside `id`, so the correlation and the inner filters read the
/// document's fields.
///
/// A cut on a collection that keeps no history answers
/// `LiteError::Unsupported`, as [`scan_collection_with_columns`] decides.
pub(crate) async fn inner_rows_at<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    scope: SystemTimeScope,
) -> Result<(Vec<String>, Vec<HashMap<String, Value>>), LiteError> {
    let (columns, mut rows) = scan_collection_with_columns(engine, collection, scope).await?;
    if is_strict(engine, collection) {
        return Ok((columns, rows));
    }
    for row in &mut rows {
        let Some(Value::Bytes(body)) = row.remove("data") else {
            continue;
        };
        // A document body is a plain map or a native object.
        let fields = nodedb_types::decode_object(&body).map_err(|e| LiteError::Serialization {
            detail: format!("decode LATERAL row of '{collection}': {e}"),
        })?;
        if let Value::Object(fields) = fields {
            for (name, value) in fields {
                row.entry(name).or_insert(value);
            }
        }
    }
    Ok((columns, rows))
}

/// LATERAL equi-correlated top-K scan.
///
/// For each row produced by `outer_plan`, injects `correlation_keys` values as
/// equality filters on `inner_collection`, applies any non-correlated
/// `inner_filters`, sorts by `inner_order_by`, takes the top `inner_limit`
/// rows, and merges them with the outer row.  Supports LEFT join semantics
/// (preserve outer rows with no inner match). Every inner scan reads
/// `inner_collection` at `inner_scope`.
pub async fn execute_lateral_top_k<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    outer_plan: &PhysicalPlan,
    spec: LateralTopKSpec<'_>,
    inner_scope: SystemTimeScope,
) -> Result<QueryResult, LiteError> {
    let LateralTopKSpec {
        outer_alias,
        inner_collection,
        inner_filters,
        inner_order_by,
        inner_limit,
        inner_computed,
        correlation_keys,
        lateral_alias,
        projection,
        join_filters,
        on_subqueries,
        left_join,
    } = spec;
    let outer_rows = execute_nested_plan(engine, outer_plan).await?;
    let base_inner_filters = decode_filters(inner_filters)?;
    let computed = decode_inner_computed(inner_computed)?;
    let on = decode_filters(join_filters)?;
    let crs = engine.crs_context();
    let effective_limit = if inner_limit == 0 {
        usize::MAX
    } else {
        inner_limit
    };
    let (_, inner_all) = inner_rows_at(engine, inner_collection, inner_scope).await?;
    let on_tests = physical_on_tests(engine, on_subqueries).await?;

    let mut output: Vec<HashMap<String, Value>> = Vec::new();

    for outer_row in &outer_rows {
        // Build correlated equality filters from outer row values.
        let mut filters = base_inner_filters.clone();
        for (outer_col, inner_col) in correlation_keys {
            let val = outer_row.get(outer_col).cloned().unwrap_or(Value::Null);
            filters.push(ScanFilter {
                field: inner_col.clone(),
                op: FilterOp::Eq,
                value: val,
                clauses: Vec::new(),
                expr: None,
            });
        }

        // Apply all filters to the inner rows scanned once above.
        let mut inner_rows = apply_filters(inner_all.clone(), &filters, &crs)?;

        sort_inner_rows(
            &mut inner_rows,
            inner_order_by,
            outer_row,
            outer_alias,
            &crs,
        )?;

        // Take top inner_limit.
        inner_rows.truncate(effective_limit);

        let outer_prefixed = prefix_row(outer_row, outer_alias);
        let mut joined = false;
        for mut inner_row in inner_rows {
            extend_inner_row(&mut inner_row, outer_row, outer_alias, &computed, &crs)?;
            let inner_prefixed = prefix_row(&inner_row, lateral_alias);
            let merged = merge_rows(&outer_prefixed, &inner_prefixed, None);
            if passes_on(&merged, &on, &crs)? && on_tests.pass(&merged, &crs)? {
                joined = true;
                output.push(merged);
            }
        }
        if !joined && left_join {
            // A LEFT join keeps the outer row with null inner columns.
            output.push(outer_prefixed);
        }
    }

    let projected = apply_projection(output, projection);
    Ok(maps_to_result(projected))
}

// ── Nested-plan re-entry ─────────────────────────────────────────────────────

/// Execute an arbitrary `PhysicalPlan` via the Lite visitor, returning rows as maps.
///
/// This is the canonical re-entry point for sub-plans carried inside QueryOp
/// variants (LateralTopK, LateralLoop).  It creates a fresh `LiteDataPlaneVisitor`,
/// dispatches the plan through `nodedb_physical::dispatch`, and materialises
/// the result into column-keyed maps.
pub(crate) async fn execute_nested_plan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    plan: &PhysicalPlan,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let mut visitor = LiteDataPlaneVisitor::new(engine);
    let fut = nodedb_physical::dispatch(&mut visitor, plan)?;
    let result = fut.await?;
    Ok(rows_to_maps(result))
}

// ── Sorting ──────────────────────────────────────────────────────────────────

/// Sort `rows` by `order_by`. A column key reads the row's field. Any
/// other key evaluates its expression over the row.
pub(crate) fn sort_rows(
    rows: &mut Vec<HashMap<String, Value>>,
    order_by: &[SortKeySpec],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if order_by.is_empty() {
        return Ok(());
    }
    // An expression key is fallible and a comparator cannot propagate, so
    // every key is evaluated once before the sort.
    let mut decorated = Vec::with_capacity(rows.len());
    for row in std::mem::take(rows) {
        let document = Value::Object(row.clone());
        let keys = order_by
            .iter()
            .map(|key| match key.as_column() {
                Some(field) => Ok(row.get(field).cloned().unwrap_or(Value::Null)),
                None => key.expr.eval(&document, crs).map_err(LiteError::from),
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        decorated.push((keys, row));
    }
    decorated.sort_by(|(a, _), (b, _)| {
        for (key, (va, vb)) in order_by.iter().zip(a.iter().zip(b)) {
            // NULL placement is absolute; the direction never flips it.
            let ord = match key.order_nulls(va == &Value::Null, vb == &Value::Null) {
                Some(ord) => ord,
                None => key.direct(compare_values(va, vb)),
            };
            if ord != std::cmp::Ordering::Equal {
                return ord;
            }
        }
        std::cmp::Ordering::Equal
    });
    rows.extend(decorated.into_iter().map(|(_, row)| row));
    Ok(())
}

fn compare_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    match (a, b) {
        (Value::Integer(x), Value::Integer(y)) => x.cmp(y),
        (Value::Float(x), Value::Float(y)) => x.partial_cmp(y).unwrap_or(std::cmp::Ordering::Equal),
        (Value::String(x), Value::String(y)) => x.cmp(y),
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::Null, Value::Null) => std::cmp::Ordering::Equal,
        (Value::Null, _) => std::cmp::Ordering::Less,
        (_, Value::Null) => std::cmp::Ordering::Greater,
        _ => std::cmp::Ordering::Equal,
    }
}

// ── ON predicate ─────────────────────────────────────────────────────────────

/// Whether the merged row `row` passes the ON predicate `on`.
pub(crate) fn passes_on(
    row: &HashMap<String, Value>,
    on: &[ScanFilter],
    crs: &CrsContext<'_>,
) -> Result<bool, LiteError> {
    if on.is_empty() {
        return Ok(true);
    }
    Ok(!apply_filters(vec![row.clone()], on, crs)?.is_empty())
}

// ── Alias prefix ─────────────────────────────────────────────────────────────

pub(crate) fn prefix_row(row: &HashMap<String, Value>, alias: &str) -> HashMap<String, Value> {
    if alias.is_empty() {
        return row.clone();
    }
    row.iter()
        .map(|(k, v)| (format!("{alias}.{k}"), v.clone()))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn emp(id: i64, dept: i64, salary: i64) -> HashMap<String, Value> {
        let mut m = HashMap::new();
        m.insert("emp_id".to_string(), Value::Integer(id));
        m.insert("dept_id".to_string(), Value::Integer(dept));
        m.insert("salary".to_string(), Value::Integer(salary));
        m
    }

    fn dept(dept_id: i64, name: &str) -> HashMap<String, Value> {
        let mut m = HashMap::new();
        m.insert("dept_id".to_string(), Value::Integer(dept_id));
        m.insert("name".to_string(), Value::String(name.to_string()));
        m
    }

    /// For each department, get top-3 employees by salary descending.
    #[test]
    fn test_lateral_top_k_top3_by_salary() {
        let departments = vec![dept(1, "Engineering"), dept(2, "Marketing")];
        let employees = vec![
            emp(1, 1, 90000),
            emp(2, 1, 80000),
            emp(3, 1, 70000),
            emp(4, 1, 60000),
            emp(5, 1, 50000),
            emp(6, 2, 55000),
            emp(7, 2, 45000),
        ];

        let inner_limit = 3usize;
        let mut all_output: Vec<HashMap<String, Value>> = Vec::new();

        for outer_row in &departments {
            let dept_val = outer_row.get("dept_id").cloned().unwrap_or(Value::Null);
            let filters = vec![ScanFilter {
                field: "dept_id".to_string(),
                op: FilterOp::Eq,
                value: dept_val,
                clauses: Vec::new(),
                expr: None,
            }];
            let mut inner_rows = apply_filters(
                employees.clone(),
                &filters,
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .expect("filter evaluation failed");
            sort_rows(
                &mut inner_rows,
                &[SortKeySpec::column("salary", false)],
                &nodedb_crs::CrsContext::builtin_only(),
            )
            .expect("sort");
            inner_rows.truncate(inner_limit);
            for inner_row in inner_rows {
                let mut merged = outer_row.clone();
                merged.extend(inner_row);
                all_output.push(merged);
            }
        }

        // dept 1: top 3 employees (90k/80k/70k); dept 2: only 2 employees → total 5 rows.
        assert_eq!(all_output.len(), 5);
        // First row (dept 1 top) should be the highest earner.
        assert_eq!(all_output[0]["salary"], Value::Integer(90000));
    }

    #[test]
    fn test_sort_rows_ascending_and_descending() {
        let mut rows: Vec<HashMap<String, Value>> = (0..3)
            .map(|i| {
                let mut m = HashMap::new();
                m.insert("n".to_string(), Value::Integer([3i64, 1, 2][i]));
                m
            })
            .collect();
        let crs = nodedb_crs::CrsContext::builtin_only();
        sort_rows(&mut rows, &[SortKeySpec::column("n", true)], &crs).expect("sort");
        assert_eq!(rows[0]["n"], Value::Integer(1));
        sort_rows(&mut rows, &[SortKeySpec::column("n", false)], &crs).expect("sort");
        assert_eq!(rows[0]["n"], Value::Integer(3));
    }

    #[test]
    fn an_expression_key_sorts_by_its_value() {
        use nodedb_query::expr::SqlExpr as QExpr;
        let mut rows: Vec<HashMap<String, Value>> = [3i64, 1, 2]
            .into_iter()
            .map(|n| HashMap::from([("n".to_string(), Value::Integer(n))]))
            .collect();
        // ORDER BY -n ASC puts the largest n first.
        let negated = SortKeySpec {
            expr: QExpr::Negate(Box::new(QExpr::Column("n".into()))),
            ascending: true,
            nulls_first: false,
        };
        sort_rows(
            &mut rows,
            &[negated],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort");
        let order: Vec<&Value> = rows.iter().map(|row| &row["n"]).collect();
        assert_eq!(
            order,
            [&Value::Integer(3), &Value::Integer(2), &Value::Integer(1)]
        );
    }
}
