// SPDX-License-Identifier: Apache-2.0
//! SQL-visitor lowering of an Aggregate plan.
//!
//! A join with no SELECT list emits merged rows that key each field
//! `qualifier.column`. The planner qualifies every column reference over
//! them, so a computed key or argument reads the qualified key. Any other
//! input emits rows keyed by bare column name.

use nodedb_physical::physical_plan::query::AggregateSpec;
use nodedb_physical::physical_plan::{PARAMETERIZED_AGGREGATE_FUNCTIONS, SortKeySpec};
use nodedb_query::expr::GroupKeySpec;
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_sql::AggregateVisitArgs;
use nodedb_sql::planner::agg_naming::group_key_row_name;
use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::query::{AggregateExpr, SortKey};
use nodedb_sql::types_expr::SqlExpr;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::expr_convert::{convert_sql_expr, convert_sql_expr_qualified};
use crate::query::query_ops::aggregate::{
    AggregatePlan, apply_group_key_aliases, execute_aggregate,
};
use crate::query::query_ops::joins::common::rows_to_maps;
use crate::storage::engine::StorageEngine;

use super::adapter::LiteFut;
use super::having_eval::{apply_having_result, make_agg_alias_map};

/// How the aggregate's input rows key their fields.
#[derive(Clone, Copy, PartialEq, Eq)]
enum InputFieldNames {
    /// Each field is keyed by its bare column name.
    Bare,
    /// Each field is keyed `qualifier.column`, as in a join's merged rows.
    Qualified,
}

impl InputFieldNames {
    /// The field names of the rows `input` produces.
    fn of(input: &SqlPlan) -> Self {
        if emits_merged_rows(input) {
            Self::Qualified
        } else {
            Self::Bare
        }
    }

    /// `expr` lowered to evaluate over one input row.
    fn expr(self, expr: &SqlExpr) -> Result<QExpr, LiteError> {
        match self {
            Self::Bare => convert_sql_expr(expr),
            Self::Qualified => convert_sql_expr_qualified(expr, &|key: &str| Ok(key.to_string())),
        }
    }
}

/// Whether `input` emits merged rows keyed `qualifier.column`: a join with
/// no SELECT list, or a tail with no SELECT list over one.
fn emits_merged_rows(input: &SqlPlan) -> bool {
    match input {
        SqlPlan::Join { projection, .. } => projection.is_empty(),
        SqlPlan::Subquery {
            input, projection, ..
        } => projection.is_empty() && emits_merged_rows(input),
        _ => false,
    }
}

/// Convert a `nodedb_sql` `AggregateExpr` to a physical `AggregateSpec`
/// over input rows named by `names`.
///
/// A computed argument (including a `FILTER` clause the planner folded into
/// a `CASE`) is evaluated per row. `DISTINCT` selects the deduplicating
/// accumulator. A parameterized aggregate (`approx_topk`,
/// `approx_percentile`, `percentile_cont`) is refused: Lite has no
/// accumulator for one.
fn sql_agg_to_spec(
    agg: &AggregateExpr,
    names: InputFieldNames,
) -> Result<AggregateSpec, LiteError> {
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
        Some(other) => ("*".to_string(), Some(names.expr(other)?)),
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

/// Convert a SQL `SortKey` over the aggregated rows into a [`SortKeySpec`].
/// A column key reads the output column of its name. Any other key
/// evaluates over the output row.
fn sort_key_to_spec(k: &SortKey) -> Result<SortKeySpec, LiteError> {
    let expr = match &k.expr {
        SqlExpr::Column { name, .. } => QExpr::Column(name.clone()),
        other => convert_sql_expr(other)?,
    };
    Ok(SortKeySpec {
        expr,
        ascending: k.ascending,
        nulls_first: k.nulls_first,
    })
}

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
    let names = InputFieldNames::of(input);
    let input = input.clone();
    let group_by_aliases = group_by_aliases.to_vec();
    // A bare column groups by field extraction. Any other key is computed
    // per row, such as `GROUP BY date_trunc('day', ts)`. Each key lands under
    // the planner's row name for it. HAVING, ORDER BY and the grouped SELECT
    // list bind to that name. The SELECT-list alias renames the key after
    // HAVING and ORDER BY.
    let group_cols: Vec<GroupKeySpec> = group_by
        .iter()
        .enumerate()
        .map(|(index, key)| {
            let output_name = group_key_row_name(key, index);
            match key {
                SqlExpr::Column { table, name } => Ok(GroupKeySpec {
                    output_name,
                    field: Some(row_key(table.as_deref(), name)),
                    expr: None,
                }),
                other => Ok(GroupKeySpec {
                    output_name,
                    field: None,
                    expr: Some(names.expr(other)?),
                }),
            }
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let agg_specs = aggregates
        .iter()
        .map(|agg| sql_agg_to_spec(agg, names))
        .collect::<Result<Vec<_>, LiteError>>()?;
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
                rls_filters: &[],
                having: &[],
                sort_keys: &sort_pairs,
                grouping_sets: &gs,
            },
            &engine.crs_context(),
        )?;
        // LIMIT counts the groups HAVING keeps, in the sorted order.
        let mut result =
            apply_having_result(result, &having_post, &agg_alias_map, &engine.crs_context())?;
        result.rows.truncate(limit);
        apply_group_key_aliases(&mut result, group_cols.len(), &group_by_aliases);
        Ok(result)
    }))
}
