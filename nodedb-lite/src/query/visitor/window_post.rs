// SPDX-License-Identifier: Apache-2.0

//! Window-function pass of scan post-processing.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::window::{WindowError, WindowFuncSpec, WindowOrderKey};
use nodedb_sql::types::query::WindowSpec;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::expr_convert::{convert_sql_expr, convert_sql_expr_qualified};
use nodedb_query::expr::types::SqlExpr as QExpr;
use nodedb_sql::types_expr::SqlExpr;

/// Evaluate `window_specs` over the whole result and append one column per
/// spec. A no-op when `window_specs` is empty.
///
/// Over a join's merged rows a qualified column reads the merged-row key
/// `qualifier.column`, as every other clause over those rows does.
pub(crate) fn apply_window_functions(
    result: &mut QueryResult,
    window_specs: &[WindowSpec],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if window_specs.is_empty() {
        return Ok(());
    }
    let merged = super::scan_post::is_merged_rows(&result.columns);
    let converted = window_specs
        .iter()
        .map(|spec| convert_one_window_spec(spec, merged))
        .collect::<Result<Vec<_>, LiteError>>()?;
    let column_index: HashMap<String, usize> = result
        .columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.clone(), i))
        .collect();
    let new_cols = nodedb_query::window::evaluate_window_functions_value(
        &mut result.rows,
        &column_index,
        crs,
        &converted,
    )
    .map_err(|e| match e {
        // An expression fault keeps its own class, such as a CRS fault.
        WindowError::Eval(eval) => LiteError::from(eval),
        other => LiteError::BadRequest {
            detail: format!("window function evaluation failed: {other}"),
        },
    })?;
    let stored = result.columns.len();
    result.columns.extend(new_cols);
    replace_shadowed_columns(result, stored);
    Ok(())
}

/// Move each window value whose alias names one of the first `stored`
/// columns into that column, as in PostgreSQL. The value replaces the
/// stored one, so every later reader of the name reads the window's value.
fn replace_shadowed_columns(result: &mut QueryResult, stored: usize) {
    let moves: Vec<(usize, usize)> = result
        .columns
        .iter()
        .enumerate()
        .skip(stored)
        .filter_map(|(added, name)| {
            result
                .columns
                .iter()
                .take(stored)
                .position(|column| column == name)
                .map(|target| (added, target))
        })
        .collect();
    if moves.is_empty() {
        return;
    }
    let moved = |index: usize| moves.iter().any(|(added, _)| *added == index);
    for row in &mut result.rows {
        for &(added, target) in &moves {
            if let Some(value) = row.get(added).cloned()
                && let Some(slot) = row.get_mut(target)
            {
                *slot = value;
            }
        }
        *row = std::mem::take(row)
            .into_iter()
            .enumerate()
            .filter(|(index, _)| !moved(*index))
            .map(|(_, value)| value)
            .collect();
    }
    result.columns = std::mem::take(&mut result.columns)
        .into_iter()
        .enumerate()
        .filter(|(index, _)| !moved(*index))
        .map(|(_, column)| column)
        .collect();
}

/// `expr` in the query-side form. Over merged rows (`merged`), a qualified
/// column reads the merged-row key it names.
fn convert(expr: &SqlExpr, merged: bool) -> Result<QExpr, LiteError> {
    if merged {
        convert_sql_expr_qualified(expr, &super::scan_post::merged_key)
    } else {
        convert_sql_expr(expr)
    }
}

fn convert_one_window_spec(spec: &WindowSpec, merged: bool) -> Result<WindowFuncSpec, LiteError> {
    let args: Result<Vec<_>, _> = spec.args.iter().map(|e| convert(e, merged)).collect();
    let partition_by: Result<Vec<_>, LiteError> = spec
        .partition_by
        .iter()
        .map(|e| {
            convert(e, merged).map_err(|err| LiteError::BadRequest {
                detail: format!("PARTITION BY expression cannot be lowered: {err}"),
            })
        })
        .collect();
    let order_by: Result<Vec<_>, LiteError> = spec
        .order_by
        .iter()
        .map(|k| {
            let expr = convert(&k.expr, merged).map_err(|err| LiteError::BadRequest {
                detail: format!("ORDER BY expression cannot be lowered: {err}"),
            })?;
            Ok(WindowOrderKey {
                expr,
                ascending: k.ascending,
                nulls_first: k.nulls_first,
            })
        })
        .collect();

    Ok(WindowFuncSpec {
        alias: spec.alias.clone(),
        func_name: spec.function.to_lowercase(),
        args: args?,
        partition_by: partition_by?,
        order_by: order_by?,
        frame: spec.frame.clone(),
    })
}

#[cfg(test)]
mod tests {
    use nodedb_types::value::Value;

    use super::*;

    #[test]
    fn a_window_alias_that_names_a_stored_column_replaces_it() {
        let mut result = QueryResult {
            columns: vec!["k".into(), "qty".into(), "k".into(), "rn".into()],
            rows: vec![vec![
                Value::String("i1".into()),
                Value::Integer(20),
                Value::Integer(1),
                Value::Integer(2),
            ]],
            rows_affected: 0,
            command: None,
        };
        replace_shadowed_columns(&mut result, 2);
        assert_eq!(result.columns, ["k", "qty", "rn"]);
        assert_eq!(
            result.rows,
            [vec![
                Value::Integer(1),
                Value::Integer(20),
                Value::Integer(2)
            ]]
        );
    }
}
