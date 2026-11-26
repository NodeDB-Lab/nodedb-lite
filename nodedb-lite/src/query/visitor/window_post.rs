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
    result.columns.extend(new_cols);
    Ok(())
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
