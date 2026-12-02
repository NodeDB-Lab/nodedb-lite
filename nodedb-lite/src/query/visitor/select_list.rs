// SPDX-License-Identifier: Apache-2.0

//! The SELECT-list columns of an aggregate's rows.
//!
//! An aggregate emits every GROUP BY key, then every aggregate. Its own
//! HAVING, ORDER BY and LIMIT read all of them. A key or an aggregate the
//! SELECT list does not name is hidden, such as `x + 1` in
//! `SELECT count(*) FROM t GROUP BY x + 1`, or an aggregate only HAVING
//! reads.
//!
//! The rows of a statement, a set-operation branch, a CTE definition or a
//! write source are a relation. That relation holds the SELECT-list items
//! alone, in SELECT-list order, as on Origin. A tail the planner sets over
//! the aggregate reads its rows before they become a relation, so the tail
//! still reads every hidden key.

use nodedb_sql::types::SqlPlan;
use nodedb_sql::types::query::AggOutputSlot;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;

/// The SELECT-list slots of the aggregate whose rows `plan` emits, with
/// its key count and aggregate count. `None` when `plan` emits
/// other rows, or when the aggregate records no SELECT list.
fn emitted_aggregate(plan: &SqlPlan) -> Option<(&[AggOutputSlot], usize, usize)> {
    match plan {
        SqlPlan::Aggregate {
            output_order,
            group_by,
            aggregates,
            ..
        } if !output_order.is_empty() => {
            Some((output_order.as_slice(), group_by.len(), aggregates.len()))
        }
        SqlPlan::Cte(cte) => emitted_aggregate(&cte.outer),
        // A tail with no SELECT list and no window passes the aggregate's
        // rows through, such as an OFFSET over the groups.
        SqlPlan::Subquery {
            input,
            projection,
            window_functions,
            ..
        } if projection.is_empty() && window_functions.is_empty() => emitted_aggregate(input),
        _ => None,
    }
}

/// Keep only the SELECT-list columns of `result`, the rows of `plan`, in
/// SELECT-list order. Rows of any plan but an aggregate stay as they are.
pub(crate) fn show_select_list(plan: &SqlPlan, result: &mut QueryResult) -> Result<(), LiteError> {
    let Some((slots, keys, aggregates)) = emitted_aggregate(plan) else {
        return Ok(());
    };
    let width = keys + aggregates;
    if result.columns.len() != width {
        return Err(LiteError::Query(format!(
            "aggregate rows carry {} columns, but the plan names {keys} GROUP BY keys and \
             {aggregates} aggregates",
            result.columns.len()
        )));
    }
    let positions: Vec<usize> = slots
        .iter()
        .map(|slot| match slot {
            AggOutputSlot::GroupKey(index) => *index,
            AggOutputSlot::Aggregate(index) => keys + index,
        })
        .collect();
    result.columns = pick(&result.columns, &positions)?;
    for row in &mut result.rows {
        *row = pick(row, &positions)?;
    }
    Ok(())
}

/// The entries of `items` at `positions`, in that order.
fn pick<T: Clone>(items: &[T], positions: &[usize]) -> Result<Vec<T>, LiteError> {
    positions
        .iter()
        .map(|&position| {
            items.get(position).cloned().ok_or_else(|| {
                LiteError::Query(format!(
                    "aggregate SELECT-list position {position} is past the {} columns of its rows",
                    items.len()
                ))
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use nodedb_sql::types_expr::SqlExpr;
    use nodedb_types::value::Value;

    use super::*;

    fn grouped(output_order: Vec<AggOutputSlot>) -> SqlPlan {
        let key = |name: &str| SqlExpr::Column {
            table: None,
            name: name.into(),
        };
        SqlPlan::Aggregate {
            input: Box::new(SqlPlan::ConstantResult {
                columns: Vec::new(),
                values: Vec::new(),
                cast_types: Vec::new(),
                volatile: false,
            }),
            group_by: vec![key("a"), key("b")],
            group_by_aliases: Vec::new(),
            output_order,
            aggregates: Vec::new(),
            having: Vec::new(),
            limit: usize::MAX,
            grouping_sets: None,
            sort_keys: Vec::new(),
        }
    }

    fn rows() -> QueryResult {
        QueryResult {
            columns: vec!["a".into(), "b".into()],
            rows: vec![vec![Value::Integer(1), Value::Integer(2)]],
            rows_affected: 0,
            command: None,
        }
    }

    #[test]
    fn a_hidden_key_leaves_and_the_list_order_holds() {
        let mut result = rows();
        show_select_list(&grouped(vec![AggOutputSlot::GroupKey(1)]), &mut result)
            .expect("select list");
        assert_eq!(result.columns, ["b".to_string()]);
        assert_eq!(result.rows, vec![vec![Value::Integer(2)]]);
    }

    #[test]
    fn an_aggregate_with_no_recorded_list_keeps_every_column() {
        let mut result = rows();
        show_select_list(&grouped(Vec::new()), &mut result).expect("select list");
        assert_eq!(result.columns.len(), 2);
    }
}
