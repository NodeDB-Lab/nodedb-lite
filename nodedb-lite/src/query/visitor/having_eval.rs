// SPDX-License-Identifier: Apache-2.0
//! Post-aggregate HAVING predicate evaluator.
//!
//! `sql_filters_to_metadata` cannot encode HAVING predicates that reference
//! aggregate function calls (e.g. `SUM(salary) > 100`). This module evaluates
//! such predicates directly on `QueryResult` rows after aggregation.
//!
//! Evaluation is three-valued. A comparison with a NULL operand is
//! UNKNOWN, `NOT` of UNKNOWN is UNKNOWN, and `AND` / `OR` follow SQL's
//! truth tables. HAVING keeps a group only when its predicate
//! is TRUE. A field the row cannot resolve leaves its predicate TRUE.

use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_query::expr::{EvalError, OutOfRange};
use nodedb_query::value_ops::{coerced_eq, partial_compare_values};
use nodedb_sql::types::filter::{CompareOp, Filter, FilterExpr};
use nodedb_sql::types::query::AggregateExpr;
use nodedb_sql::types_expr::{BinaryOp, SqlExpr, SqlValue, UnaryOp};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;

/// Build a lookup: canonical aggregate key → result alias for HAVING.
///
/// For example, `SUM(salary) AS total` produces the key `"sum(salary)"` →
/// `"total"`.
pub(super) fn make_agg_alias_map(aggregates: &[AggregateExpr]) -> HashMap<String, String> {
    aggregates
        .iter()
        .map(|a| {
            // The CANONICAL key, `sum(salary)`: the key the planner rewrites
            // HAVING's aggregate calls to. A computed argument is named by its
            // source text and a FILTER clause is appended, so each aggregate
            // gets its own key. HAVING arrives naming this key while the row
            // carries the alias. This map bridges the two.
            (
                nodedb_sql::planner::agg_naming::aggregate_output_key(a),
                a.alias.clone(),
            )
        })
        .collect()
}

/// Resolve a HAVING field reference against a result row.
///
/// A plain column hits directly. A canonical aggregate key (`sum(salary)`)
/// does not — the row carries that aggregate under its output alias — so it is
/// resolved through `agg_map` first. Lookup is case-insensitive on the
/// function name because SQL is.
fn lookup_field<'a>(
    row: &HashMap<&str, &'a Value>,
    agg_map: &HashMap<String, String>,
    field: &str,
) -> Option<&'a Value> {
    if let Some(v) = row.get(field) {
        return Some(*v);
    }
    let alias = agg_map
        .get(field)
        .or_else(|| agg_map.get(&field.to_lowercase()))?;
    row.get(alias.as_str()).copied()
}

/// The SQL truth value of a HAVING predicate over one group row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    fn of(holds: bool) -> Self {
        if holds { Self::True } else { Self::False }
    }

    /// SQL `AND`: FALSE when either side is FALSE, else UNKNOWN when either
    /// side is UNKNOWN, else TRUE.
    fn and(self, other: Self) -> Self {
        match (self, other) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, Self::True) => Self::True,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
        }
    }

    /// SQL `OR`: TRUE when either side is TRUE, else UNKNOWN when either side
    /// is UNKNOWN, else FALSE.
    fn or(self, other: Self) -> Self {
        match (self, other) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, Self::False) => Self::False,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
        }
    }

    /// SQL `NOT`: UNKNOWN stays UNKNOWN.
    fn negate(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }

    /// `self`, negated when `negated` holds.
    fn negated_if(self, negated: bool) -> Self {
        if negated { self.negate() } else { self }
    }
}

/// Apply HAVING `Filter` predicates directly on a `QueryResult`.
///
/// Used when the HAVING predicate contains aggregate function expressions that
/// `sql_filters_to_metadata` cannot encode. Uses `agg_alias_map` to resolve
/// aggregate function calls to their result column aliases. A group stays
/// only when every predicate is TRUE. An arithmetic error, such as an
/// integer result past the `bigint` range, fails the statement.
pub(super) fn apply_having_result(
    result: QueryResult,
    having: &[Filter],
    agg_alias_map: &HashMap<String, String>,
) -> Result<QueryResult, LiteError> {
    if having.is_empty() {
        return Ok(result);
    }
    let QueryResult {
        columns,
        rows,
        rows_affected,
        command,
    } = result;
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        let map: HashMap<&str, &Value> = columns
            .iter()
            .zip(row.iter())
            .map(|(c, v)| (c.as_str(), v))
            .collect();
        let mut keep = true;
        for filter in having {
            if eval_having_filter(filter, &map, agg_alias_map)? != Truth::True {
                keep = false;
                break;
            }
        }
        if keep {
            kept.push(row);
        }
    }
    Ok(QueryResult {
        columns,
        rows: kept,
        rows_affected,
        command,
    })
}

/// The SQL truth of `f` over `row`.
fn eval_having_filter(
    f: &Filter,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
) -> Result<Truth, LiteError> {
    eval_having_expr(&f.expr, row, agg_map)
}

fn eval_having_expr(
    expr: &FilterExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
) -> Result<Truth, LiteError> {
    Ok(match expr {
        FilterExpr::Comparison { field, op, value } => {
            match lookup_field(row, agg_map, field.as_str()) {
                Some(rv) => compare_values(rv, *op, &sql_value_to_ndb(value)),
                None => Truth::True,
            }
        }
        FilterExpr::And(filters) => {
            let mut truth = Truth::True;
            for f in filters {
                truth = truth.and(eval_having_filter(f, row, agg_map)?);
            }
            truth
        }
        FilterExpr::Or(filters) => {
            let mut truth = Truth::False;
            for f in filters {
                truth = truth.or(eval_having_filter(f, row, agg_map)?);
            }
            truth
        }
        FilterExpr::Not(f) => eval_having_filter(f, row, agg_map)?.negate(),
        FilterExpr::InList { field, values } => match lookup_field(row, agg_map, field.as_str()) {
            Some(rv) => {
                let mut truth = Truth::False;
                for v in values {
                    truth = truth.or(compare_values(rv, CompareOp::Eq, &sql_value_to_ndb(v)));
                }
                truth
            }
            None => Truth::True,
        },
        FilterExpr::Between { field, low, high } => {
            match lookup_field(row, agg_map, field.as_str()) {
                Some(rv) => compare_values(rv, CompareOp::Ge, &sql_value_to_ndb(low))
                    .and(compare_values(rv, CompareOp::Le, &sql_value_to_ndb(high))),
                None => Truth::True,
            }
        }
        FilterExpr::IsNull { field } => {
            Truth::of(lookup_field(row, agg_map, field.as_str()).is_none_or(|v| *v == Value::Null))
        }
        FilterExpr::IsNotNull { field } => {
            Truth::of(lookup_field(row, agg_map, field.as_str()).is_some_and(|v| *v != Value::Null))
        }
        FilterExpr::Expr(sql_expr) => eval_sql_expr_bool(sql_expr, row, agg_map)?,
    })
}

/// Evaluate a `SqlExpr` to an optional `Value` against a result row.
/// `None` is a value the row cannot resolve.
///
/// Aggregate function calls (e.g. `SUM(salary)`) are resolved to their alias
/// columns via `agg_map`.
fn eval_sql_expr_value(
    expr: &SqlExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
) -> Result<Option<Value>, LiteError> {
    Ok(match expr {
        SqlExpr::Literal(v) => Some(sql_value_to_ndb(v)),
        SqlExpr::Column { name, .. } => lookup_field(row, agg_map, name.as_str()).cloned(),
        SqlExpr::Function { name, args, .. } => {
            let func_lower = name.to_lowercase();
            let field = args
                .first()
                .map(|a| match a {
                    SqlExpr::Column { name, .. } => name.clone(),
                    SqlExpr::Wildcard => "*".to_string(),
                    other => format!("{other:?}"),
                })
                .unwrap_or_default();
            agg_map
                .get(&format!("{func_lower}({field})"))
                .and_then(|alias| row.get(alias.as_str()).map(|v| (*v).clone()))
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let (Some(lv), Some(rv)) = (
                eval_sql_expr_value(left, row, agg_map)?,
                eval_sql_expr_value(right, row, agg_map)?,
            ) else {
                return Ok(None);
            };
            arithmetic(&lv, *op, &rv)?
        }
        _ => None,
    })
}

/// `left op right` for an arithmetic `op`. A NULL operand gives NULL.
/// Integer arithmetic is checked: a result past the `i64` range is
/// SQLSTATE `22003`, and a zero divisor is `22012`, as the shared
/// evaluator reports them. `None` for an operator or operand pair with no
/// arithmetic form.
fn arithmetic(left: &Value, op: BinaryOp, right: &Value) -> Result<Option<Value>, LiteError> {
    if !matches!(
        op,
        BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div
    ) {
        return Ok(None);
    }
    if left.is_null() || right.is_null() {
        return Ok(Some(Value::Null));
    }
    let as_float = |v: &Value| match v {
        Value::Integer(i) => Some(*i as f64),
        Value::Float(f) => Some(*f),
        _ => None,
    };
    if let (Value::Integer(a), Value::Integer(b)) = (left, right) {
        let (a, b) = (*a, *b);
        if matches!(op, BinaryOp::Div) && b == 0 {
            return Err(EvalError::DivisionByZero.into());
        }
        let result = match op {
            BinaryOp::Add => a.checked_add(b),
            BinaryOp::Sub => a.checked_sub(b),
            BinaryOp::Mul => a.checked_mul(b),
            _ => a.checked_div(b),
        };
        return result
            .map(|n| Some(Value::Integer(n)))
            .ok_or_else(|| EvalError::OutOfRange(OutOfRange::Bigint).into());
    }
    let (Some(a), Some(b)) = (as_float(left), as_float(right)) else {
        return Ok(None);
    };
    if matches!(op, BinaryOp::Div) && b == 0.0 {
        return Err(EvalError::DivisionByZero.into());
    }
    Ok(Some(Value::Float(match op {
        BinaryOp::Add => a + b,
        BinaryOp::Sub => a - b,
        BinaryOp::Mul => a * b,
        _ => a / b,
    })))
}

/// Evaluate a `SqlExpr` as a predicate.
fn eval_sql_expr_bool(
    expr: &SqlExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
) -> Result<Truth, LiteError> {
    Ok(match expr {
        SqlExpr::BinaryOp { left, op, right } => {
            let cmp_op = match op {
                BinaryOp::And => {
                    return Ok(eval_sql_expr_bool(left, row, agg_map)?
                        .and(eval_sql_expr_bool(right, row, agg_map)?));
                }
                BinaryOp::Or => {
                    return Ok(eval_sql_expr_bool(left, row, agg_map)?
                        .or(eval_sql_expr_bool(right, row, agg_map)?));
                }
                BinaryOp::Eq => CompareOp::Eq,
                BinaryOp::Ne => CompareOp::Ne,
                BinaryOp::Gt => CompareOp::Gt,
                BinaryOp::Ge => CompareOp::Ge,
                BinaryOp::Lt => CompareOp::Lt,
                BinaryOp::Le => CompareOp::Le,
                _ => return Ok(Truth::True),
            };
            let (Some(lv), Some(rv)) = (
                eval_sql_expr_value(left, row, agg_map)?,
                eval_sql_expr_value(right, row, agg_map)?,
            ) else {
                return Ok(Truth::True);
            };
            compare_values(&lv, cmp_op, &rv)
        }
        SqlExpr::UnaryOp {
            op: UnaryOp::Not,
            expr: inner,
        } => eval_sql_expr_bool(inner, row, agg_map)?.negate(),
        SqlExpr::IsNull {
            expr: inner,
            negated,
        } => {
            let is_null =
                eval_sql_expr_value(inner, row, agg_map)?.is_none_or(|v| v == Value::Null);
            Truth::of(is_null).negated_if(*negated)
        }
        SqlExpr::InList {
            expr: inner,
            list,
            negated,
        } => {
            let Some(probe) = eval_sql_expr_value(inner, row, agg_map)? else {
                return Ok(Truth::True);
            };
            let mut truth = Truth::False;
            for item in list {
                let Some(item) = eval_sql_expr_value(item, row, agg_map)? else {
                    return Ok(Truth::True);
                };
                truth = truth.or(compare_values(&probe, CompareOp::Eq, &item));
            }
            truth.negated_if(*negated)
        }
        SqlExpr::Between {
            expr: inner,
            low,
            high,
            negated,
        } => {
            let (Some(v), Some(lo), Some(hi)) = (
                eval_sql_expr_value(inner, row, agg_map)?,
                eval_sql_expr_value(low, row, agg_map)?,
                eval_sql_expr_value(high, row, agg_map)?,
            ) else {
                return Ok(Truth::True);
            };
            compare_values(&v, CompareOp::Ge, &lo)
                .and(compare_values(&v, CompareOp::Le, &hi))
                .negated_if(*negated)
        }
        _ => match eval_sql_expr_value(expr, row, agg_map)? {
            Some(Value::Bool(b)) => Truth::of(b),
            Some(Value::Null) => Truth::Unknown,
            Some(_) | None => Truth::True,
        },
    })
}

/// `left op right` through the shared typed comparison: numbers of any kind
/// compare by value, instants by time. A NULL operand is UNKNOWN.
fn compare_values(left: &Value, op: CompareOp, right: &Value) -> Truth {
    if left.is_null() || right.is_null() {
        return Truth::Unknown;
    }
    let order = || partial_compare_values(left, right);
    Truth::of(match op {
        CompareOp::Eq => coerced_eq(left, right),
        CompareOp::Ne => !coerced_eq(left, right),
        CompareOp::Gt => order() == Some(Ordering::Greater),
        CompareOp::Ge => matches!(order(), Some(Ordering::Greater | Ordering::Equal)),
        CompareOp::Lt => order() == Some(Ordering::Less),
        CompareOp::Le => matches!(order(), Some(Ordering::Less | Ordering::Equal)),
    })
}

fn sql_value_to_ndb(v: &SqlValue) -> Value {
    match v {
        SqlValue::String(s) => Value::String(s.clone()),
        SqlValue::Int(i) => Value::Integer(*i),
        SqlValue::Float(f) => Value::Float(*f),
        SqlValue::Bool(b) => Value::Bool(*b),
        SqlValue::Null => Value::Null,
        _ => Value::Null,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn comparison(field: &str, op: CompareOp, value: SqlValue) -> Filter {
        Filter {
            expr: FilterExpr::Comparison {
                field: field.into(),
                op,
                value,
            },
        }
    }

    /// The `k` of each group `having` keeps, over groups whose `total` is
    /// NULL, 5 and 10.
    fn kept(having: Filter) -> Vec<String> {
        let result = QueryResult {
            columns: vec!["k".into(), "total".into()],
            rows: vec![
                vec![Value::String("g_null".into()), Value::Null],
                vec![Value::String("g5".into()), Value::Integer(5)],
                vec![Value::String("g10".into()), Value::Integer(10)],
            ],
            rows_affected: 0,
            command: None,
        };
        apply_having_result(result, &[having], &HashMap::new())
            .expect("having")
            .rows
            .into_iter()
            .map(|row| match &row[0] {
                Value::String(k) => k.clone(),
                other => format!("{other:?}"),
            })
            .collect()
    }

    #[test]
    fn a_comparison_with_a_null_group_value_is_unknown() {
        let gt = || comparison("total", CompareOp::Gt, SqlValue::Int(6));
        assert_eq!(kept(gt()), ["g10"]);
        assert_eq!(
            kept(Filter {
                expr: FilterExpr::Not(Box::new(gt())),
            }),
            ["g5"]
        );
        assert_eq!(
            kept(comparison("total", CompareOp::Ne, SqlValue::Int(5))),
            ["g10"]
        );
        assert!(kept(comparison("total", CompareOp::Eq, SqlValue::Null)).is_empty());
    }

    #[test]
    fn in_and_or_follow_three_valued_logic() {
        let in_list = || Filter {
            expr: FilterExpr::InList {
                field: "total".into(),
                values: vec![SqlValue::Int(5), SqlValue::Null],
            },
        };
        assert_eq!(kept(in_list()), ["g5"]);
        assert!(
            kept(Filter {
                expr: FilterExpr::Not(Box::new(in_list())),
            })
            .is_empty()
        );
        let or = Filter {
            expr: FilterExpr::Or(vec![
                comparison("total", CompareOp::Gt, SqlValue::Int(6)),
                comparison("k", CompareOp::Eq, SqlValue::String("g_null".into())),
            ]),
        };
        assert_eq!(kept(or), ["g_null", "g10"]);
    }

    #[test]
    fn arithmetic_over_a_null_group_value_is_unknown() {
        let column = |name: &str| SqlExpr::Column {
            table: None,
            name: name.into(),
        };
        let plus_one_gt_six = SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(column("total")),
                op: BinaryOp::Add,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
            }),
            op: BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(SqlValue::Int(6))),
        };
        assert_eq!(
            kept(Filter {
                expr: FilterExpr::Expr(plus_one_gt_six),
            }),
            ["g10"]
        );
    }

    #[test]
    fn an_integer_result_past_the_bigint_range_fails_the_statement() {
        let column = |name: &str| SqlExpr::Column {
            table: None,
            name: name.into(),
        };
        let over = |op: BinaryOp, operand: i64| Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::BinaryOp {
                    left: Box::new(column("total")),
                    op,
                    right: Box::new(SqlExpr::Literal(SqlValue::Int(operand))),
                }),
                op: BinaryOp::Gt,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
            }),
        };
        let result = QueryResult {
            columns: vec!["total".into()],
            rows: vec![vec![Value::Integer(10)]],
            rows_affected: 0,
            command: None,
        };
        for (op, operand) in [
            (BinaryOp::Add, i64::MAX),
            (BinaryOp::Sub, i64::MIN),
            (BinaryOp::Mul, i64::MAX),
        ] {
            let error = apply_having_result(result.clone(), &[over(op, operand)], &HashMap::new())
                .expect_err("the result is past the bigint range");
            assert!(
                matches!(error, LiteError::NumericValueOutOfRange { .. }),
                "{op:?}: {error}"
            );
        }
        let division = Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::BinaryOp {
                    left: Box::new(column("total")),
                    op: BinaryOp::Div,
                    right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
                }),
                op: BinaryOp::Gt,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
            }),
        };
        assert!(apply_having_result(result, &[division], &HashMap::new()).is_err());
    }
}
