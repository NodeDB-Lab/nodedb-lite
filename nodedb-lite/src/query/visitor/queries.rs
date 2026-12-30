// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering for query-shaped SqlPlan variants:
//! Join, RangeScan, Cte, Subquery.

use nodedb_sql::types::filter::{CompareOp, Filter, FilterExpr};
use nodedb_sql::types::{SortKey, SqlPlan};
use nodedb_sql::types_expr::{BinaryOp, SqlExpr, SqlValue};
use nodedb_sql::{JoinVisitArgs, RangeScanPlan, ScanVisitArgs, SubqueryVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::query_ops::joins::inline_hash::execute_inline_hash_join;
use crate::query::query_ops::joins::spec::JoinSpec;
use crate::query::query_ops::lateral_columns::{InnerColumns, unpruned_scan};
use crate::query::txn::block::TxnBlock;
use crate::storage::engine::StorageEngine;

use super::adapter::LiteFut;
use super::join_open::{JoinOpen, open_inputs};
use super::join_outputs::{JoinSides, emitted_outputs};
use super::join_predicate::join_conditions;
use super::projection::join_projections;
use super::scan_post::{ScanPostArgs, apply_scan_post_processing_shaped};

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
    // The physical join name the executors read: `anti_null_aware` for
    // `NOT IN`, `anti_null_aware_correlated` for a correlated `NOT IN`,
    // `scalar_cross` for a WHERE scalar subquery and `scalar_left` for a
    // correlated one.
    let join_type_str =
        crate::query::query_ops::joins::scalar_cross::physical_join_type(join_type).to_owned();
    let projection = projection.to_vec();
    // Refuse a target list the join cannot shape before any side runs.
    join_projections(&projection, "JOIN")?;
    // A bare scan side with a SELECT list (a LATERAL subquery rewritten as
    // a join) reads every stored field, so a join key outside the list
    // resolves. The list then narrows the columns the side shows.
    let (left, left_shown) = split_side(left)?;
    let (right, right_shown) = split_side(right)?;

    Ok(Box::pin(async move {
        let (left_input, right_input) = open_inputs(
            engine,
            context,
            JoinOpen {
                left: &left,
                right: &right,
                left_shown: left_shown.as_ref(),
                right_shown: right_shown.as_ref(),
                join_type: &join_type_str,
                projection: &projection,
            },
        )
        .await?;
        let outputs = super::join_outputs::resolve_join_outputs(JoinSides {
            left: &left_input,
            right: &right_input,
            left_shown: left_shown.as_ref(),
            right_shown: right_shown.as_ref(),
            join_type: &join_type_str,
            projection: &projection,
        })?;
        let (proj, evaluated) = emitted_outputs(
            outputs,
            &join_type_str,
            &projection,
            &left_input.fields,
            left_input.envelope_identity(),
        );
        let conditions =
            join_conditions(&left_input, &right_input, &on, condition.as_ref(), &filters)?;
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
                on: &conditions.on,
                join_type: &join_type_str,
                limit,
                projection: &proj,
                post_filters: &conditions.post_filters,
                residual: conditions.residual.as_ref(),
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
    plan: &RangeScanPlan,
) -> Result<LiteFut<'a>, LiteError> {
    // `nodedb-sql` stores `plan.field` in canonical JSON-path form (`$.n`),
    // while `MetadataFilter` / `SortKey` look up bare field names (`n`).
    let field = plan.field.strip_prefix("$.").unwrap_or(&plan.field);
    let mut filters = Vec::with_capacity(plan.filters.len() + 2);
    if let Some(lower) = &plan.lower {
        filters.push(range_bound_filter(
            field,
            if plan.lower_inclusive {
                CompareOp::Ge
            } else {
                CompareOp::Gt
            },
            lower,
            plan.case_insensitive,
        ));
    }
    if let Some(upper) = &plan.upper {
        filters.push(range_bound_filter(
            field,
            if plan.upper_inclusive {
                CompareOp::Le
            } else {
                CompareOp::Lt
            },
            upper,
            plan.case_insensitive,
        ));
    }
    filters.extend(plan.filters.iter().cloned());

    let default_sort = [SortKey {
        expr: SqlExpr::Column {
            table: None,
            name: field.to_owned(),
        },
        ascending: plan.ascending,
        nulls_first: false,
    }];
    let sort_keys = if plan.sort_keys.is_empty() {
        default_sort.as_slice()
    } else {
        plan.sort_keys.as_slice()
    };

    // Leave `projection` empty here because `engine_execute` projects
    // `SqlPlan::RangeScan` once against its source shape.
    super::adapter::lower_scan(
        engine,
        txn,
        &ScanVisitArgs {
            collection: &plan.collection,
            alias: plan.alias.as_deref(),
            engine: plan.engine,
            filters: &filters,
            projection: &[],
            sort_keys,
            limit: plan.limit,
            offset: plan.offset,
            distinct: false,
            window_functions: &[],
            temporal: &plan.temporal,
        },
    )
}

fn range_bound_filter(
    field: &str,
    op: CompareOp,
    value: &SqlValue,
    case_insensitive: bool,
) -> Filter {
    if !case_insensitive {
        return Filter {
            expr: FilterExpr::Comparison {
                field: field.to_owned(),
                op,
                value: value.clone(),
            },
        };
    }
    let bin_op = match op {
        CompareOp::Ge => BinaryOp::Ge,
        CompareOp::Gt => BinaryOp::Gt,
        CompareOp::Le => BinaryOp::Le,
        CompareOp::Lt => BinaryOp::Lt,
        CompareOp::Eq => BinaryOp::Eq,
        CompareOp::Ne => BinaryOp::Ne,
    };
    let lower_fn = |expr: SqlExpr| SqlExpr::Function {
        name: "LOWER".to_owned(),
        args: vec![expr],
        distinct: false,
    };
    Filter {
        expr: FilterExpr::Expr(SqlExpr::BinaryOp {
            left: Box::new(lower_fn(SqlExpr::Column {
                table: None,
                name: field.to_owned(),
            })),
            op: bin_op,
            right: Box::new(lower_fn(SqlExpr::Literal(value.clone()))),
        }),
    }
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
        let rows = engine.execute_rows(&input, context).await?;
        let shape = super::subquery_envelope::tail_shape(
            &input,
            rows.shape,
            &projection,
            !window_functions.is_empty(),
        );
        let result = if shape == crate::query::statement_rows::RowShape::Relational {
            rows.relational()?
        } else {
            rows.result
        };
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
            shape,
        )
    }))
}

#[cfg(test)]
#[path = "join_semantics_tests.rs"]
mod join_semantics_tests;

#[cfg(test)]
#[path = "historical_index_tests.rs"]
mod historical_index_tests;
