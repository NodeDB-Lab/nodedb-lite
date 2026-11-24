// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering for query-shaped SqlPlan variants:
//! Aggregate, Join, DocumentIndexLookup, RangeScan, Cte, Subquery.

use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::document::DocumentOp;
use nodedb_physical::physical_plan::query::AggregateSpec;
use nodedb_physical::physical_plan::{PARAMETERIZED_AGGREGATE_FUNCTIONS, SortKeySpec};
use nodedb_query::expr::GroupKeySpec;
use nodedb_sql::types::query::{AggregateExpr, SortKey};
use nodedb_sql::types_expr::{SqlExpr, SqlValue};
use nodedb_sql::{
    AggregateVisitArgs, DocumentIndexLookupVisitArgs, JoinVisitArgs, SubqueryVisitArgs,
};

use crate::error::LiteError;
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
        Some(SqlExpr::Column { name, .. }) => (name.clone(), None),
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

fn convert_aggregates(aggs: &[AggregateExpr]) -> Result<Vec<AggregateSpec>, LiteError> {
    aggs.iter().map(sql_agg_to_spec).collect()
}

/// Convert a SQL `SortKey` into the physical-plan [`SortKeySpec`].
///
/// A bare column becomes a pushable key. Anything computed becomes a
/// deliberately NON-column spec, so `SortKeySpec::as_column()` reports `None`
/// and every consumer skips it — which is what already happened in practice:
/// the previous code stringified the expression with `format!("{other:?}")`
/// and used that as a column name, which could never match a real column. Same
/// observable ordering, but the limitation is now explicit in the type instead
/// of hidden behind an unmatchable name.
fn sort_key_to_spec(k: &SortKey) -> SortKeySpec {
    match &k.expr {
        SqlExpr::Column { name, .. } => SortKeySpec::column(name.clone(), k.ascending),
        _ => SortKeySpec {
            expr: nodedb_query::expr::SqlExpr::Literal(nodedb_types::value::Value::Null),
            ascending: k.ascending,
            // Same PostgreSQL default `SortKeySpec::column` applies:
            // ASC → NULLS LAST, DESC → NULLS FIRST.
            nulls_first: !k.ascending,
        },
    }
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
            SqlExpr::Column { name, .. } => Ok(GroupKeySpec::column(name.clone())),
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
    let sort_pairs: Vec<SortKeySpec> = sort_keys.iter().map(sort_key_to_spec).collect();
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
    let left = left.clone();
    let right = right.clone();
    let on = on.to_vec();
    let limit = limit.unwrap_or(usize::MAX);
    // The physical join name the planner gives the type, as Origin's
    // executors read it: `anti_null_aware` for `NOT IN`.
    let join_type_str = join_type.as_str().to_owned();
    let proj = join_projections(projection, "JOIN")?;

    Ok(Box::pin(async move {
        let left_result = engine
            .execute_rows(&left, context.clone())
            .await?
            .relational()?;
        let right_result = engine.execute_rows(&right, context).await?.relational()?;

        let left_input = super::join_input::JoinInput::new(
            &left,
            left_result,
            crate::query::statement_rows::RowShape::Relational,
        )?;
        let right_input = super::join_input::JoinInput::new(
            &right,
            right_result,
            crate::query::statement_rows::RowShape::Relational,
        )?;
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

        execute_inline_hash_join(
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
        )
    }))
}

// ── DocumentIndexLookup ──────────────────────────────────────────────────────

pub(super) fn lower_document_index_lookup<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: DocumentIndexLookupVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let DocumentIndexLookupVisitArgs {
        collection,
        engine: producer_engine,
        field,
        value,
        filters,
        projection,
        sort_keys,
        limit,
        offset,
        distinct,
        window_functions,
        case_insensitive,
        temporal,
        ..
    } = args;
    let collection = collection.to_string();
    let field = field.to_string();
    let temporal = *temporal;
    // The planner already lowercased the value for a case-insensitive index.
    let probe = sql_value_to_value(value)?;
    let filters = filters.to_vec();
    let sort_keys = sort_keys.to_vec();
    let window_functions = window_functions.to_vec();
    let projection = projection.to_vec();

    // The fetch returns every indexed match in full: residual filters,
    // ORDER BY, projection, OFFSET and LIMIT all run in post-processing.
    Ok(Box::pin(async move {
        let vector_primary =
            crate::query::document_ops::reads_vector_primary::declared(engine, &collection).await?;
        let shape = if vector_primary {
            crate::query::statement_rows::RowShape::Relational
        } else {
            crate::query::statement_rows::RowShape::from_engine(producer_engine)
        };
        let raw = if temporal.is_temporal() || vector_primary {
            let mut historical = engine
                .execute_scan_at(&collection, &producer_engine, &temporal)
                .await?;
            let (path, _) = crate::index::canonical_field(&field);
            let mut rows = Vec::with_capacity(historical.rows.len());
            for row in historical.rows {
                let public = shape.row_value(&historical.columns, &row)?;
                if crate::index::document::matches_field_probe(
                    &path,
                    case_insensitive,
                    &public,
                    &probe,
                ) {
                    rows.push(row);
                }
            }
            historical.rows = rows;
            historical
        } else {
            crate::query::document_ops::index_reads::indexed_fetch(
                engine,
                &collection,
                &field,
                &probe,
                usize::MAX,
                0,
            )
            .await?
        };
        // The planner retains every `also` equality in residual filters.
        // Only the driving equality is removed and replayed above.
        let crs = engine.crs_context();
        apply_scan_post_processing_shaped(
            raw,
            ScanPostArgs {
                filters: &filters,
                sort_keys: &sort_keys,
                window_specs: &window_functions,
                projection: &projection,
                sequences: engine.sequences(),
                limit,
                offset,
                distinct,
                crs: &crs,
            },
            shape,
        )
    }))
}

// ── RangeScan ────────────────────────────────────────────────────────────────

pub(super) fn lower_range_scan<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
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
