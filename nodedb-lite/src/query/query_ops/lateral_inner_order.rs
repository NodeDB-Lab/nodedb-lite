// SPDX-License-Identifier: Apache-2.0

//! The inner ORDER BY of a LATERAL join, bound to one outer row.
//!
//! A sort key names inner columns unqualified and outer columns by their
//! marked qualifier. The inner rows carry only inner fields. So each outer
//! column becomes the outer row's value before the inner rows sort.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_query::expr::SqlExpr;
use nodedb_query::working_field::lateral_outer_column;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::query_ops::lateral_outer_filter::outer_field;
use crate::query::query_ops::lateral_top_k::sort_rows;

/// Sort `rows`, the inner rows of `outer`, by `order_by`.
///
/// A column under the marked outer qualifier reads the `outer` field that
/// [`outer_field`] names. Every other column is an inner column and stays.
/// A field `outer` lacks reads NULL.
pub(crate) fn sort_inner_rows(
    rows: &mut Vec<HashMap<String, Value>>,
    order_by: &[SortKeySpec],
    outer: &HashMap<String, Value>,
    outer_alias: &str,
    crs: &CrsContext<'_>,
) -> Result<(), LiteError> {
    if !order_by.iter().any(|key| reads_outer(&key.expr)) {
        return sort_rows(rows, order_by, crs);
    }
    let bound: Vec<SortKeySpec> = order_by
        .iter()
        .map(|key| SortKeySpec {
            expr: bind_outer_columns(&key.expr, outer, outer_alias),
            ascending: key.ascending,
            nulls_first: key.nulls_first,
        })
        .collect();
    sort_rows(rows, &bound, crs)
}

/// Whether `expr` reads an outer column, which its marked qualifier names.
fn reads_outer(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Column(name) => lateral_outer_column(name).is_some(),
        SqlExpr::Literal(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => false,
        SqlExpr::BinaryOp { left, right, .. }
        | SqlExpr::QuantifiedCompare { left, right, .. }
        | SqlExpr::NullIf(left, right) => reads_outer(left) || reads_outer(right),
        SqlExpr::Negate(inner)
        | SqlExpr::Cast { expr: inner, .. }
        | SqlExpr::IsNull { expr: inner, .. } => reads_outer(inner),
        SqlExpr::Function { args, .. } | SqlExpr::Coalesce(args) => args.iter().any(reads_outer),
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => {
            operand.as_deref().is_some_and(reads_outer)
                || when_thens
                    .iter()
                    .any(|(when, then)| reads_outer(when) || reads_outer(then))
                || else_expr.as_deref().is_some_and(reads_outer)
        }
    }
}

/// `expr` with each outer column replaced by `outer`'s value.
pub(crate) fn bind_outer_columns(
    expr: &SqlExpr,
    outer: &HashMap<String, Value>,
    outer_alias: &str,
) -> SqlExpr {
    let bind = |e: &SqlExpr| bind_outer_columns(e, outer, outer_alias);
    let bind_box = |e: &SqlExpr| Box::new(bind(e));
    match expr {
        SqlExpr::Column(name) => match outer_field(name, outer_alias) {
            Some(field) => SqlExpr::Literal(outer.get(field).cloned().unwrap_or(Value::Null)),
            None => expr.clone(),
        },
        SqlExpr::Literal(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => expr.clone(),
        SqlExpr::BinaryOp { left, op, right } => SqlExpr::BinaryOp {
            left: bind_box(left),
            op: *op,
            right: bind_box(right),
        },
        SqlExpr::Negate(inner) => SqlExpr::Negate(bind_box(inner)),
        SqlExpr::Function { name, args } => SqlExpr::Function {
            name: name.clone(),
            args: args.iter().map(bind).collect(),
        },
        SqlExpr::Cast {
            expr: inner,
            to_type,
        } => SqlExpr::Cast {
            expr: bind_box(inner),
            to_type: *to_type,
        },
        SqlExpr::Case {
            operand,
            when_thens,
            else_expr,
        } => SqlExpr::Case {
            operand: operand.as_deref().map(bind_box),
            when_thens: when_thens
                .iter()
                .map(|(when, then)| (bind(when), bind(then)))
                .collect(),
            else_expr: else_expr.as_deref().map(bind_box),
        },
        SqlExpr::Coalesce(args) => SqlExpr::Coalesce(args.iter().map(bind).collect()),
        SqlExpr::NullIf(a, b) => SqlExpr::NullIf(bind_box(a), bind_box(b)),
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => SqlExpr::QuantifiedCompare {
            left: bind_box(left),
            op: *op,
            all: *all,
            right: bind_box(right),
        },
        SqlExpr::IsNull {
            expr: inner,
            negated,
        } => SqlExpr::IsNull {
            expr: bind_box(inner),
            negated: *negated,
        },
    }
}

#[cfg(test)]
mod tests {
    use nodedb_query::expr::BinaryOp;

    use super::*;

    fn row(pairs: &[(&str, i64)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), Value::Integer(*v)))
            .collect()
    }

    /// The marked name the planner gives outer column `relation.column`.
    fn outer(qualified: &str) -> SqlExpr {
        SqlExpr::Column(nodedb_query::working_field::lateral_outer_name(qualified))
    }

    /// `|amount - u.target|` ascending: the inner row nearest the outer
    /// row's target sorts first.
    #[test]
    fn an_outer_column_in_a_key_reads_the_outer_row() {
        let crs = CrsContext::builtin_only();
        let distance = SqlExpr::Function {
            name: "abs".into(),
            args: vec![SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column("amount".into())),
                op: BinaryOp::Sub,
                right: Box::new(outer("u.target")),
            }],
        };
        let key = SortKeySpec {
            expr: distance,
            ascending: true,
            nulls_first: false,
        };
        let mut rows = vec![row(&[("amount", 10)]), row(&[("amount", 30)])];
        sort_inner_rows(&mut rows, &[key], &row(&[("target", 28)]), "u", &crs).expect("sort");
        assert_eq!(rows[0].get("amount"), Some(&Value::Integer(30)));
    }

    #[test]
    fn a_merged_outer_row_reads_the_full_name() {
        let merged = row(&[("a.target", 7)]);
        let bound = bind_outer_columns(&outer("a.target"), &merged, "");
        assert_eq!(bound, SqlExpr::Literal(Value::Integer(7)));
        let missing = bind_outer_columns(&outer("u.gone"), &merged, "u");
        assert_eq!(missing, SqlExpr::Literal(Value::Null));
    }

    /// An inner column qualified like the outer relation stays inner.
    #[test]
    fn an_inner_column_named_like_the_outer_relation_stays_inner() {
        let column = SqlExpr::Column("u.target".into());
        assert!(!reads_outer(&column));
        let bound = bind_outer_columns(&column, &row(&[("target", 7)]), "u");
        assert_eq!(bound, column);
    }

    #[test]
    fn quantified_compare_reads_and_binds_outer_columns() {
        let expr = SqlExpr::QuantifiedCompare {
            left: Box::new(SqlExpr::Column("amount".into())),
            op: BinaryOp::Gt,
            all: true,
            right: Box::new(outer("u.bounds")),
        };
        assert!(reads_outer(&expr));
        let bound = bind_outer_columns(&expr, &row(&[("bounds", 42)]), "u");
        assert_eq!(
            bound,
            SqlExpr::QuantifiedCompare {
                left: Box::new(SqlExpr::Column("amount".into())),
                op: BinaryOp::Gt,
                all: true,
                right: Box::new(SqlExpr::Literal(Value::Integer(42))),
            }
        );
    }
}
