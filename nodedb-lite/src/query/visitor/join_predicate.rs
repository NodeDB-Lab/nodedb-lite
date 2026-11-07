// SPDX-License-Identifier: Apache-2.0
//! Qualified ON and WHERE predicate compilation for JOIN rows.

use crate::{
    error::LiteError,
    query::{expr_convert::convert_sql_expr_qualified, filter_convert::filter_to_qexpr_with},
};
use nodedb_query::{
    expr::SqlExpr,
    scan_filter::{FilterOp, ScanFilter},
};
use nodedb_sql::types::filter::Filter;
use nodedb_types::Value;

pub(super) fn expression(expr: SqlExpr) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(expr),
    }
}

pub(super) fn compile(
    filters: &[Filter],
    resolve: &dyn Fn(&str) -> Result<String, LiteError>,
) -> Result<Vec<ScanFilter>, LiteError> {
    filters
        .iter()
        .map(|filter| {
            let expr = filter_to_qexpr_with(
                filter,
                &|expr| convert_sql_expr_qualified(expr, resolve),
                resolve,
            )?;
            Ok(expression(expr))
        })
        .collect()
}
