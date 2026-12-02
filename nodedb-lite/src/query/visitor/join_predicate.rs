// SPDX-License-Identifier: Apache-2.0
//! Qualified ON and WHERE predicate compilation for JOIN rows.
//!
//! A WHERE clause over merged rows lowers as Origin lowers a join's post
//! filters. An AND splits into one filter per arm. An OR keeps one clause
//! list per arm. A column compared with a column or a literal is a field
//! filter, which matches nothing when either operand is absent or NULL, as
//! SQL's unknown. Any other predicate evaluates as one expression.

use crate::{
    error::LiteError,
    query::{expr_convert::convert_sql_expr_qualified, filter_convert::filter_to_qexpr_with},
};
use nodedb_query::{
    expr::{BinaryOp, SqlExpr},
    scan_filter::{FilterOp, ScanFilter},
};
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types_expr::SqlExpr as SqlExprAst;
use nodedb_types::Value;

use super::join_input::{JoinInput, resolve_column};

pub(super) fn expression(expr: SqlExpr) -> ScanFilter {
    ScanFilter {
        field: String::new(),
        op: FilterOp::Expr,
        value: Value::Null,
        clauses: Vec::new(),
        expr: Some(expr),
    }
}

/// The resolved ON keys, residual predicate, and encoded post filters of a join.
pub(super) struct JoinConditions {
    pub(super) on: Vec<(String, String)>,
    pub(super) residual: Option<ScanFilter>,
    pub(super) post_filters: Vec<u8>,
}

/// Resolves the join keys, the residual `condition`, and the WHERE `filters`
/// over the merged rows of both sides.
pub(super) fn join_conditions(
    left: &JoinInput,
    right: &JoinInput,
    on: &[(String, String)],
    condition: Option<&SqlExprAst>,
    filters: &[Filter],
) -> Result<JoinConditions, LiteError> {
    let on = on
        .iter()
        .map(|(left_key, right_key)| {
            Ok((
                left.resolve_key(left_key, "left")?,
                right.resolve_key(right_key, "right")?,
            ))
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let resolve = |key: &str| resolve_column(left, right, key);
    let residual = condition
        .map(|condition| convert_sql_expr_qualified(condition, &resolve).map(expression))
        .transpose()?;
    let post_filters = compile(filters, &resolve)?;
    let post_filters =
        zerompk::to_msgpack_vec(&post_filters).map_err(|error| LiteError::Serialization {
            detail: format!("encode JOIN filters: {error}"),
        })?;
    Ok(JoinConditions {
        on,
        residual,
        post_filters,
    })
}

pub(super) fn compile(
    filters: &[Filter],
    resolve: &dyn Fn(&str) -> Result<String, LiteError>,
) -> Result<Vec<ScanFilter>, LiteError> {
    let mut compiled = Vec::with_capacity(filters.len());
    for filter in filters {
        let expr = filter_to_qexpr_with(
            filter,
            &|expr| convert_sql_expr_qualified(expr, resolve),
            resolve,
        )?;
        lower(expr, &mut compiled);
    }
    Ok(compiled)
}

/// Push the filters `expr` lowers to onto `out`.
fn lower(expr: SqlExpr, out: &mut Vec<ScanFilter>) {
    match expr {
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::And,
            right,
        } => {
            lower(*left, out);
            lower(*right, out);
        }
        SqlExpr::BinaryOp {
            left,
            op: BinaryOp::Or,
            right,
        } => {
            let mut left_clause = Vec::new();
            lower(*left, &mut left_clause);
            let mut right_clause = Vec::new();
            lower(*right, &mut right_clause);
            out.push(ScanFilter {
                field: String::new(),
                op: FilterOp::Or,
                value: Value::Null,
                clauses: vec![left_clause, right_clause],
                expr: None,
            });
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let filter = match field_filter(&left, op, &right) {
                Some(filter) => filter,
                None => expression(SqlExpr::BinaryOp { left, op, right }),
            };
            out.push(filter);
        }
        other => out.push(expression(other)),
    }
}

/// The field filter of `left op right`: a column compared with a column or
/// a literal. `None` for any other operand pair or operator.
fn field_filter(left: &SqlExpr, op: BinaryOp, right: &SqlExpr) -> Option<ScanFilter> {
    let SqlExpr::Column(field) = left else {
        return None;
    };
    let (op, value) = match right {
        SqlExpr::Column(other) => (column_op(op)?, Value::String(other.clone())),
        SqlExpr::Literal(value) => (literal_op(op)?, value.clone()),
        _ => return None,
    };
    Some(ScanFilter {
        field: field.clone(),
        op,
        value,
        clauses: Vec::new(),
        expr: None,
    })
}

/// The column-vs-column filter operator of the comparison `op`.
fn column_op(op: BinaryOp) -> Option<FilterOp> {
    Some(match op {
        BinaryOp::Eq => FilterOp::EqColumn,
        BinaryOp::NotEq => FilterOp::NeColumn,
        BinaryOp::Gt => FilterOp::GtColumn,
        BinaryOp::GtEq => FilterOp::GteColumn,
        BinaryOp::Lt => FilterOp::LtColumn,
        BinaryOp::LtEq => FilterOp::LteColumn,
        // A null-safe comparison matches a NULL operand, which a field
        // filter never does, so it evaluates as one expression. Any other
        // operator is no comparison.
        BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom
        | BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Mod
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat => return None,
    })
}

/// The column-vs-literal filter operator of the comparison `op`.
fn literal_op(op: BinaryOp) -> Option<FilterOp> {
    Some(match op {
        BinaryOp::Eq => FilterOp::Eq,
        BinaryOp::NotEq => FilterOp::Ne,
        BinaryOp::Gt => FilterOp::Gt,
        BinaryOp::GtEq => FilterOp::Gte,
        BinaryOp::Lt => FilterOp::Lt,
        BinaryOp::LtEq => FilterOp::Lte,
        // A null-safe comparison matches a NULL operand, which a field
        // filter never does, so it evaluates as one expression. Any other
        // operator is no comparison.
        BinaryOp::IsDistinctFrom
        | BinaryOp::IsNotDistinctFrom
        | BinaryOp::Add
        | BinaryOp::Sub
        | BinaryOp::Mul
        | BinaryOp::Div
        | BinaryOp::Mod
        | BinaryOp::And
        | BinaryOp::Or
        | BinaryOp::Concat => return None,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_crs::CrsContext;

    use super::*;

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column(name.into())
    }

    fn compare(left: SqlExpr, op: BinaryOp, right: SqlExpr) -> SqlExpr {
        SqlExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
        }
    }

    fn matches(filters: &[ScanFilter], fields: &[(&str, Value)]) -> bool {
        let row: HashMap<String, Value> = fields
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect();
        ScanFilter::all_match_value(filters, &Value::Object(row), &CrsContext::builtin_only())
            .expect("evaluate")
    }

    #[test]
    fn a_comparison_with_an_absent_or_null_operand_matches_nothing() {
        let mut filters = Vec::new();
        lower(
            compare(column("l.amount"), BinaryOp::Gt, column("s.v")),
            &mut filters,
        );
        assert_eq!(filters[0].op, FilterOp::GtColumn);
        assert!(!matches(&filters, &[("l.amount", Value::Integer(10))]));
        assert!(!matches(
            &filters,
            &[("l.amount", Value::Integer(10)), ("s.v", Value::Null)]
        ));
        assert!(matches(
            &filters,
            &[("l.amount", Value::Integer(10)), ("s.v", Value::Integer(5))]
        ));
        let mut below = Vec::new();
        lower(
            compare(
                column("r.x"),
                BinaryOp::Lt,
                SqlExpr::Literal(Value::Integer(5)),
            ),
            &mut below,
        );
        assert_eq!(below[0].op, FilterOp::Lt);
        assert!(!matches(&below, &[]));
    }

    #[test]
    fn a_null_safe_comparison_evaluates_as_an_expression() {
        let mut columns = Vec::new();
        lower(
            compare(column("l.k"), BinaryOp::IsNotDistinctFrom, column("r.k")),
            &mut columns,
        );
        assert_eq!(columns[0].op, FilterOp::Expr);
        assert!(matches(
            &columns,
            &[("l.k", Value::Null), ("r.k", Value::Null)]
        ));
        assert!(matches(&columns, &[]));
        assert!(!matches(
            &columns,
            &[("l.k", Value::Integer(1)), ("r.k", Value::Null)]
        ));
        let mut literal = Vec::new();
        lower(
            compare(
                column("r.x"),
                BinaryOp::IsDistinctFrom,
                SqlExpr::Literal(Value::Integer(5)),
            ),
            &mut literal,
        );
        assert_eq!(literal[0].op, FilterOp::Expr);
        assert!(matches(&literal, &[("r.x", Value::Null)]));
        assert!(!matches(&literal, &[("r.x", Value::Integer(5))]));
    }

    #[test]
    fn a_not_equal_with_a_null_operand_matches_nothing() {
        let mut ne = Vec::new();
        lower(
            compare(
                column("r.x"),
                BinaryOp::NotEq,
                SqlExpr::Literal(Value::Integer(5)),
            ),
            &mut ne,
        );
        assert_eq!(ne[0].op, FilterOp::Ne);
        assert!(matches(&ne, &[("r.x", Value::Integer(4))]));
        assert!(!matches(&ne, &[("r.x", Value::Null)]));
        assert!(!matches(&ne, &[]));
        let mut ne_column = Vec::new();
        lower(
            compare(column("l.x"), BinaryOp::NotEq, column("r.x")),
            &mut ne_column,
        );
        assert!(!matches(
            &ne_column,
            &[("l.x", Value::Integer(1)), ("r.x", Value::Null)]
        ));
        let mut negated = Vec::new();
        lower(
            compare(
                compare(
                    column("r.x"),
                    BinaryOp::Gt,
                    SqlExpr::Literal(Value::Integer(5)),
                ),
                BinaryOp::Eq,
                SqlExpr::Literal(Value::Bool(false)),
            ),
            &mut negated,
        );
        assert!(matches(&negated, &[("r.x", Value::Integer(4))]));
        assert!(!matches(&negated, &[("r.x", Value::Null)]));
    }

    #[test]
    fn and_splits_and_or_keeps_one_clause_list_per_arm() {
        let one = compare(
            column("a"),
            BinaryOp::Eq,
            SqlExpr::Literal(Value::Integer(1)),
        );
        let two = compare(
            column("b"),
            BinaryOp::Eq,
            SqlExpr::Literal(Value::Integer(2)),
        );
        let mut both = Vec::new();
        lower(compare(one.clone(), BinaryOp::And, two.clone()), &mut both);
        assert_eq!(both.len(), 2);
        let mut either = Vec::new();
        lower(compare(one, BinaryOp::Or, two), &mut either);
        assert_eq!(either.len(), 1);
        assert_eq!(either[0].op, FilterOp::Or);
        assert!(matches(&either, &[("b", Value::Integer(2))]));
        assert!(!matches(&either, &[("a", Value::Integer(2))]));
    }

    #[test]
    fn any_other_predicate_evaluates_as_one_expression() {
        let sum = compare(
            column("a"),
            BinaryOp::Add,
            SqlExpr::Literal(Value::Integer(1)),
        );
        let mut filters = Vec::new();
        lower(
            compare(sum, BinaryOp::Gt, SqlExpr::Literal(Value::Integer(2))),
            &mut filters,
        );
        assert_eq!(filters[0].op, FilterOp::Expr);
        assert!(matches(&filters, &[("a", Value::Integer(5))]));
    }
}
