// SPDX-License-Identifier: Apache-2.0

//! SRID codes named by expressions, using the shared geometry-function roles.

use nodedb_query::SqlExpr;
use nodedb_query::geo_functions::{literal_geometry_srid, literal_srid_code, srid_arg_position};

/// The codes one definition names, in the order the scan finds them.
#[derive(Debug, Default)]
pub(crate) struct NamedSrids {
    codes: Vec<i64>,
}

impl NamedSrids {
    /// An empty scan.
    pub(crate) fn new() -> Self {
        Self::default()
    }

    /// The codes `expr` names.
    pub(crate) fn expr(&mut self, expr: &SqlExpr) {
        match expr {
            SqlExpr::Literal(value) => {
                if let Some(code) = literal_geometry_srid(value) {
                    self.codes.push(i64::from(code));
                }
            }
            SqlExpr::Function { name, args } => {
                let at = srid_arg_position(name);
                for (i, arg) in args.iter().enumerate() {
                    if Some(i) == at
                        && let Some(code) = srid_literal(arg)
                    {
                        self.codes.push(code);
                    }
                    self.expr(arg);
                }
            }
            SqlExpr::BinaryOp { left, right, .. }
            | SqlExpr::QuantifiedCompare { left, right, .. }
            | SqlExpr::NullIf(left, right) => {
                self.expr(left);
                self.expr(right);
            }
            SqlExpr::Negate(inner)
            | SqlExpr::Cast { expr: inner, .. }
            | SqlExpr::IsNull { expr: inner, .. } => self.expr(inner),
            SqlExpr::Case {
                operand,
                when_thens,
                else_expr,
            } => {
                if let Some(operand) = operand {
                    self.expr(operand);
                }
                for (when, then) in when_thens {
                    self.expr(when);
                    self.expr(then);
                }
                if let Some(else_expr) = else_expr {
                    self.expr(else_expr);
                }
            }
            SqlExpr::Coalesce(items) => {
                for item in items {
                    self.expr(item);
                }
            }
            SqlExpr::Column(_) | SqlExpr::OldColumn(_) | SqlExpr::ExcludedColumn(_) => {}
        }
    }

    /// Every code found.
    pub(crate) fn codes(&self) -> &[i64] {
        &self.codes
    }
}

/// The code an SRID argument holds when it is a literal, through casts.
fn srid_literal(expr: &SqlExpr) -> Option<i64> {
    match expr {
        SqlExpr::Literal(value) => literal_srid_code(value),
        SqlExpr::Cast { expr, .. } => srid_literal(expr),
        _ => None,
    }
}

/// The expression `text` spells. Text the expression parser does not take
/// never evaluates on Lite, so it names nothing.
pub(super) fn text_expr(text: &str) -> Option<SqlExpr> {
    nodedb_query::expr_parse::parse_generated_expr(text)
        .ok()
        .map(|(expr, _)| expr)
}

/// A serialized expression tree, else the expression `text` spells.
pub(super) fn stored_expr(text: &str) -> Option<SqlExpr> {
    sonic_rs::from_str::<SqlExpr>(text)
        .ok()
        .or_else(|| text_expr(text))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parsed(text: &str) -> SqlExpr {
        text_expr(text).expect("parses")
    }

    #[test]
    fn each_srid_role_yields_its_code() {
        let mut named = NamedSrids::new();
        named.expr(&parsed("ST_X(ST_Transform(loc, 910042)) > 0"));
        named.expr(&parsed("ST_Distance(loc, 'SRID=910043;POINT(1 2)')"));
        named.expr(&SqlExpr::Function {
            name: "st_setsrid".into(),
            args: vec![
                parsed("ST_Point(0, 0)"),
                SqlExpr::Cast {
                    expr: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(910_045))),
                    to_type: nodedb_query::expr::CastType::Int,
                },
            ],
        });
        assert_eq!(named.codes(), &[910_042, 910_043, 910_045]);
    }

    #[test]
    fn a_number_in_another_role_names_nothing() {
        let mut named = NamedSrids::new();
        named.expr(&parsed("amount < 910042"));
        named.expr(&parsed("ST_SRID(loc) = 910042"));
        assert!(named.codes().is_empty());
    }

    #[test]
    fn quantified_compare_collects_both_sides() {
        let mut named = NamedSrids::new();
        named.expr(&SqlExpr::QuantifiedCompare {
            left: Box::new(parsed("ST_Transform(loc, 910046)")),
            op: nodedb_query::expr::BinaryOp::Eq,
            all: false,
            right: Box::new(parsed("ST_Transform(loc, 910047)")),
        });
        assert_eq!(named.codes(), &[910_046, 910_047]);
    }
}
