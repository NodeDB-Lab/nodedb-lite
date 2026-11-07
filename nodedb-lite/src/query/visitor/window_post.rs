// SPDX-License-Identifier: Apache-2.0

//! Window-function pass of scan post-processing.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::window::{WindowError, WindowFuncSpec};
use nodedb_sql::types::query::WindowSpec;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::expr_convert::convert_sql_expr;

/// Evaluate `window_specs` over the whole result and append one column per
/// spec. A no-op when `window_specs` is empty.
pub(crate) fn apply_window_functions(
    result: &mut QueryResult,
    window_specs: &[WindowSpec],
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if window_specs.is_empty() {
        return Ok(());
    }
    let converted = convert_window_specs(window_specs)?;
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
    result.columns.extend(new_cols);
    Ok(())
}

fn convert_window_specs(specs: &[WindowSpec]) -> Result<Vec<WindowFuncSpec>, LiteError> {
    specs.iter().map(convert_one_window_spec).collect()
}

fn convert_one_window_spec(spec: &WindowSpec) -> Result<WindowFuncSpec, LiteError> {
    let args: Result<Vec<_>, _> = spec.args.iter().map(convert_sql_expr).collect();
    let partition_by: Result<Vec<_>, LiteError> = spec
        .partition_by
        .iter()
        .map(|e| {
            convert_sql_expr(e).map_err(|err| LiteError::BadRequest {
                detail: format!("PARTITION BY expression cannot be lowered: {err}"),
            })
        })
        .collect();
    let order_by: Result<Vec<_>, LiteError> = spec
        .order_by
        .iter()
        .map(|k| {
            let expr = convert_sql_expr(&k.expr).map_err(|err| LiteError::BadRequest {
                detail: format!("ORDER BY expression cannot be lowered: {err}"),
            })?;
            Ok((expr, k.ascending))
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
