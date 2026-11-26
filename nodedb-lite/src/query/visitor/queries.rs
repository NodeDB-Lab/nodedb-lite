// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering for query-shaped SqlPlan variants:
//! Aggregate, Join, RangeScan, Cte, Subquery.

use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::document::DocumentOp;
use nodedb_physical::physical_plan::query::AggregateSpec;
use nodedb_physical::physical_plan::{PARAMETERIZED_AGGREGATE_FUNCTIONS, SortKeySpec};
use nodedb_query::expr::GroupKeySpec;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::query::{AggregateExpr, SortKey};
use nodedb_sql::types_expr::{SqlExpr, SqlValue};
use nodedb_sql::{AggregateVisitArgs, JoinVisitArgs, SubqueryVisitArgs};

use crate::error::LiteError;
use crate::query::document_ops::reads::{RangeRequest, range_scan_in_block};
use crate::query::engine::LiteQueryEngine;
use crate::query::expr_convert::convert_sql_expr;
use crate::query::filter_convert::sql_value_to_value;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::query::query_ops::aggregate::{
    AggregatePlan, apply_group_key_aliases, execute_aggregate,
};
use crate::query::query_ops::joins::common::rows_to_maps;
use crate::query::query_ops::joins::inline_hash::execute_inline_hash_join;
use crate::query::query_ops::joins::spec::JoinSpec;
use crate::query::query_ops::lateral_columns::{InnerColumns, unpruned_scan};
use crate::query::txn::block::TxnBlock;
use crate::storage::engine::StorageEngine;

use super::adapter::LiteFut;
use super::having_eval::{apply_having_result, make_agg_alias_map};
use super::projection::join_projections;
use super::scan_post::{ScanPostArgs, apply_scan_post_processing_shaped};

/// Convert a `nodedb_sql` `AggregateExpr` to a physical `AggregateSpec`.
///
/// A computed argument (including a `FILTER` clause the planner folded into
/// a `CASE`) is evaluated per row. `DISTINCT` selects the deduplicating
/// accumulator. A parameterized aggregate (`approx_topk`,
/// `approx_percentile`, `percentile_cont`) is refused: Lite has no
/// accumulator for one.
pub(super) fn sql_agg_to_spec(agg: &AggregateExpr) -> Result<AggregateSpec, LiteError> {
    let function = nodedb_sql::planner::agg_naming::aggregate_function_name(agg);
    if PARAMETERIZED_AGGREGATE_FUNCTIONS.contains(&function.as_str()) {
        return Err(LiteError::Unsupported {
            detail: format!(
                "aggregate function {}() is not supported in Lite",
                agg.function
            ),
        });
    }
    let (field, expr) = match agg.args.first() {
        None | Some(SqlExpr::Wildcard) => ("*".to_string(), None),
        Some(SqlExpr::Column { table, name }) => (row_key(table.as_deref(), name), None),
        Some(other) => ("*".to_string(), Some(convert_sql_expr(other)?)),
    };
    Ok(AggregateSpec {
        function,
        alias: agg.alias.clone(),
        user_alias: None,
        field,
        expr,
        param: None,
    })
}

/// The row key a column reference reads. A join's merged rows key each
/// field `qualifier.column`, and the planner qualifies a reference to them.
/// The aggregate reads a single relation's bare key when the row carries no
/// qualified one.
pub(super) fn row_key(table: Option<&str>, name: &str) -> String {
    match table {
        Some(table) => format!("{table}.{name}"),
        None => name.to_string(),
    }
}

fn convert_aggregates(aggs: &[AggregateExpr]) -> Result<Vec<AggregateSpec>, LiteError> {
    aggs.iter().map(sql_agg_to_spec).collect()
}

/// Convert a SQL `SortKey` over the aggregated rows into a [`SortKeySpec`].
/// A column key reads the output column of its name. Any other key
/// evaluates over the output row.
fn sort_key_to_spec(k: &SortKey) -> Result<SortKeySpec, LiteError> {
    let expr = match &k.expr {
        SqlExpr::Column { name, .. } => nodedb_query::expr::SqlExpr::Column(name.clone()),
        other => convert_sql_expr(other)?,
    };
    Ok(SortKeySpec {
        expr,
        ascending: k.ascending,
        nulls_first: k.nulls_first,
    })
}

// ── Aggregate ────────────────────────────────────────────────────────────────

pub(super) fn lower_aggregate<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: AggregateVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let AggregateVisitArgs {
        input,
        group_by,
        aggregates,
        having,
        limit,
        grouping_sets,
        sort_keys,
        group_by_aliases,
    } = args;
    let input = input.clone();
    let group_by_aliases = group_by_aliases.to_vec();
    // A bare column groups by field extraction; anything else is a computed key
    // (e.g. `GROUP BY date_trunc('day', ts)`) that must be evaluated per row.
    // Its output name is the SQL text the planner assigned, so HAVING/ORDER BY
    // and the result columns all agree on one label.
    let group_cols: Vec<GroupKeySpec> = group_by
        .iter()
        .enumerate()
        .map(|(i, e)| match e {
            SqlExpr::Column { table, name } => Ok(GroupKeySpec {
                output_name: name.clone(),
                field: Some(row_key(table.as_deref(), name)),
                expr: None,
            }),
            other => {
                let expr = convert_sql_expr(other)?;
                // HAVING and ORDER BY read the positional label. The
                // SELECT-list alias renames the key after them.
                Ok(GroupKeySpec {
                    output_name: format!("group_key_{i}"),
                    field: None,
                    expr: Some(expr),
                })
            }
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let agg_specs = convert_aggregates(aggregates)?;
    // Build aggregate-function → alias lookup for HAVING post-filter.
    let agg_alias_map = make_agg_alias_map(aggregates);
    // HAVING predicates always reference aggregate results (e.g. SUM(salary) > 100)
    // which are not present as named columns until after aggregation.
    // apply_having_result handles all predicate shapes via having_eval, including
    // function-call resolution through agg_alias_map. We always do the post-filter
    // and pass empty bytes to execute_aggregate (no pushdown for HAVING).
    let having_post = having.to_vec();
    let sort_pairs = sort_keys
        .iter()
        .map(sort_key_to_spec)
        .collect::<Result<Vec<_>, LiteError>>()?;
    let gs: Vec<Vec<u32>> = grouping_sets
        .unwrap_or(&[])
        .iter()
        .map(|s| s.iter().map(|&i| i as u32).collect())
        .collect();

    Ok(Box::pin(async move {
        let source_result = engine.execute_rows(&input, context).await?.relational()?;
        let rows = rows_to_maps(source_result);
        let result = execute_aggregate(
            rows,
            AggregatePlan {
                group_by: &group_cols,
                aggregates: &agg_specs,
                filters: &[],
                having: &[],
                sort_keys: &sort_pairs,
                grouping_sets: &gs,
            },
            &engine.crs_context(),
        )?;
        // LIMIT counts the groups HAVING keeps, in the sorted order.
        let mut result = apply_having_result(result, &having_post, &agg_alias_map);
        result.rows.truncate(limit);
        apply_group_key_aliases(&mut result, &group_by_aliases);
        Ok(result)
    }))
}

// ── Join ─────────────────────────────────────────────────────────────────────

pub(super) fn lower_join<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: JoinVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let JoinVisitArgs {
        left,
        right,
        on,
        join_type,
        limit,
        projection,
        filters,
        condition,
    } = args;
    let condition = condition.cloned();
    let filters = filters.to_vec();
    let on = on.to_vec();
    let limit = limit.unwrap_or(usize::MAX);
    // The physical join name the planner gives the type, as Origin's
    // executors read it: `anti_null_aware` for `NOT IN`.
    let join_type_str = join_type.as_str().to_owned();
    let projection = projection.to_vec();
    // Refuse a target list the join cannot shape before any side runs.
    join_projections(&projection, "JOIN")?;
    // A bare scan side with a SELECT list (a LATERAL subquery rewritten as
    // a join) reads every stored field, so a join key outside the list
    // resolves. The list then narrows the columns the side shows.
    let (left, left_shown) = split_side(left)?;
    let (right, right_shown) = split_side(right)?;

    Ok(Box::pin(async move {
        let bindings = context.rows.clone();
        let left_result = engine
            .execute_rows(&left, context.clone())
            .await?
            .relational()?;
        let right_result = engine.execute_rows(&right, context).await?.relational()?;
        // The catalog decides whether a side is closed and its column order.
        let left_declared =
            super::side_catalog::side_declared(engine, &bindings, &left, &left_result.columns)
                .await?;
        let right_declared =
            super::side_catalog::side_declared(engine, &bindings, &right, &right_result.columns)
                .await?;

        let mut left_input = super::join_input::JoinInput::new(
            &left,
            left_result,
            crate::query::statement_rows::RowShape::Relational,
        )?;
        left_input.declare(left_declared);
        let mut right_input = super::join_input::JoinInput::new(
            &right,
            right_result,
            crate::query::statement_rows::RowShape::Relational,
        )?;
        right_input.declare(right_declared);
        for (input, shown) in [
            (&mut left_input, &left_shown),
            (&mut right_input, &right_shown),
        ] {
            if let Some(shown) = shown {
                input.expose(shown, &engine.crs_context())?;
            }
        }
        // A semi or anti join emits only left rows, so a star lists only
        // the left side.
        let left_only = crate::query::query_ops::joins::null_aware::emits_left_only(&join_type_str);
        let mut sides = vec![left_input.star_columns(left_shown.as_ref())];
        if !left_only {
            sides.push(right_input.star_columns(right_shown.as_ref()));
        }
        let shown_columns = super::join_star::join_star_order(&sides);
        // The SELECT list of a WHERE subquery's join names the one relation's
        // columns bare. Its rows key them `<relation>.<column>`.
        let resolve_output = |key: &str| {
            if left_only {
                left_input.resolve_key(key, "left")
            } else {
                super::join_input::resolve_column(&left_input, &right_input, key)
            }
        };
        let convert = |expr: &SqlExpr| {
            crate::query::expr_convert::convert_sql_expr_qualified(expr, &resolve_output)
        };
        let mut outputs =
            super::join_outputs::join_outputs(&projection, &shown_columns, "JOIN", &convert)?;
        for output in &mut outputs {
            let super::join_outputs::JoinOutput::Field(column) = output else {
                continue;
            };
            let outer = [(&left_input, &left_shown), (&right_input, &right_shown)]
                .into_iter()
                .find_map(|(input, shown)| input.outer_source(shown.as_ref()?, &column.source));
            if let Some(outer) = outer {
                column.source = outer;
            } else if left_only
                && !left_input.fields.contains(&column.source)
                && let Ok(key) = left_input.resolve_key(&column.source, "left")
            {
                // A column no row holds stays unresolved and reads NULL.
                column.source = key;
            }
        }
        // An evaluated entry reads no single field, so the join then emits
        // every merged field and the list is built over those rows.
        let evaluates = outputs
            .iter()
            .any(|output| matches!(output, super::join_outputs::JoinOutput::Evaluated { .. }));
        let (proj, evaluated) = if evaluates {
            (Vec::new(), Some(outputs))
        } else {
            let fields: Vec<_> = outputs
                .into_iter()
                .filter_map(super::join_outputs::JoinOutput::into_field)
                .collect();
            (fields, None)
        };
        let on = on
            .iter()
            .map(|(left, right)| {
                Ok((
                    left_input.resolve_key(left, "left")?,
                    right_input.resolve_key(right, "right")?,
                ))
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        let resolve = |key: &str| super::join_input::resolve_column(&left_input, &right_input, key);
        let residual = condition
            .as_ref()
            .map(|condition| {
                crate::query::expr_convert::convert_sql_expr_qualified(condition, &resolve)
                    .map(super::join_predicate::expression)
            })
            .transpose()?;
        let post_filters = super::join_predicate::compile(&filters, &resolve)?;
        let post_filters_bytes =
            zerompk::to_msgpack_vec(&post_filters).map_err(|error| LiteError::Serialization {
                detail: format!("encode JOIN filters: {error}"),
            })?;
        let mut left_columns: Vec<_> = left_input.fields.iter().cloned().collect();
        let mut right_columns: Vec<_> = right_input.fields.iter().cloned().collect();
        left_columns.sort();
        right_columns.sort();
        let left_bytes = left_input.encode()?;
        let right_bytes = right_input.encode()?;

        let joined = execute_inline_hash_join(
            &left_bytes,
            &right_bytes,
            None,
            &JoinSpec {
                on: &on,
                join_type: &join_type_str,
                limit,
                projection: &proj,
                post_filters: &post_filters_bytes,
                residual: residual.as_ref(),
                left_columns: &left_columns,
                right_columns: &right_columns,
                sql_limit: Some(limit),
            },
            &engine.crs_context(),
        )?;
        match evaluated {
            Some(outputs) => super::join_outputs::shape(joined, &outputs, &engine.crs_context()),
            None => Ok(joined),
        }
    }))
}

/// `side` to run, and the columns its SELECT list shows when the join
/// reads it unpruned.
fn split_side(side: &SqlPlan) -> Result<(SqlPlan, Option<InnerColumns>), LiteError> {
    Ok(match unpruned_scan(side)? {
        Some((plan, shown)) => (plan, Some(shown)),
        None => (side.clone(), None),
    })
}

// ── RangeScan ────────────────────────────────────────────────────────────────

pub(super) fn lower_range_scan<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    txn: Option<&'a TxnBlock>,
    collection: &str,
    field: &str,
    lower: Option<&SqlValue>,
    upper: Option<&SqlValue>,
    limit: usize,
) -> Result<LiteFut<'a>, LiteError> {
    // Lite holds a bare collection name; DatabaseId::DEFAULT keeps it unqualified.
    let col = nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, collection);
    let fld = field.to_string();

    let encode_bound = |v: &SqlValue| -> Result<Vec<u8>, LiteError> {
        let ndb_val = sql_value_to_value(v)?;
        zerompk::to_msgpack_vec(&ndb_val).map_err(|e| LiteError::Serialization {
            detail: format!("encode range bound: {e}"),
        })
    };

    let lo_bytes: Option<Vec<u8>> = lower.map(encode_bound).transpose()?;
    let hi_bytes: Option<Vec<u8>> = upper.map(encode_bound).transpose()?;

    // A block's reads range over its own writes merged over published rows.
    if let Some(block) = txn {
        let collection = collection.to_owned();
        return Ok(Box::pin(async move {
            let request = RangeRequest {
                collection: &collection,
                field: &fld,
                lower: lo_bytes.as_deref(),
                upper: hi_bytes.as_deref(),
                limit,
            };
            range_scan_in_block(engine, block, request).await
        }));
    }

    let op = DocumentOp::RangeScan {
        collection: col,
        field: fld,
        lower: lo_bytes,
        upper: hi_bytes,
        limit,
        // Lite lowers this scan itself and applies no row-level security, so it
        // declares none rather than inventing filters it cannot enforce.
        rls_filters: Vec::new(),
        // A SQL range read answers row bodies, never their stored intervals.
        with_valid_time: false,
    };

    let mut phys = LiteDataPlaneVisitor::new(engine);
    let fut = phys.document(&op)?;

    Ok(Box::pin(fut))
}

// ── Subquery ─────────────────────────────────────────────────────────────────

/// Relational post-processing over a subquery / derived-table body, for Lite
/// single-node.
///
/// The body is materialized by executing `input`, then the outer constraints
/// the body's leaf could not absorb are applied in the same order the
/// shared scan tail uses: filter, window functions, sort, project, distinct,
/// offset, then limit. Both engines answer an
/// `ORDER BY` / `OFFSET` / `DISTINCT` over a subquery identically. Lite has no shards, so
/// there is no gather step: the body already produces the full row stream.
pub(super) fn lower_subquery<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: SubqueryVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let SubqueryVisitArgs {
        input,
        filters,
        projection,
        window_functions,
        sort_keys,
        offset,
        distinct,
        limit,
    } = args;
    let input = input.clone();
    let filters = filters.to_vec();
    let projection = projection.to_vec();
    let window_functions = window_functions.to_vec();
    let sort_keys = sort_keys.to_vec();

    Ok(Box::pin(async move {
        let result = engine.execute_rows(&input, context).await?.relational()?;
        apply_scan_post_processing_shaped(
            result,
            ScanPostArgs {
                filters: &filters,
                sort_keys: &sort_keys,
                window_specs: &window_functions,
                projection: &projection,
                sequences: engine.sequences(),
                limit,
                offset,
                distinct,
                crs: &engine.crs_context(),
            },
            crate::query::statement_rows::RowShape::Relational,
        )
    }))
}

#[cfg(test)]
#[path = "join_semantics_tests.rs"]
mod join_semantics_tests;

#[cfg(test)]
#[path = "historical_index_tests.rs"]
mod historical_index_tests;
