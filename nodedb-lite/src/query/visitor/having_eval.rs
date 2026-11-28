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
//! is TRUE.
//!
//! A field the group row does not hold reads NULL, as Origin's HAVING
//! filter reads an absent field. The planner refuses a reference to a
//! column outside GROUP BY and outside every aggregate.
//!
//! Every operator evaluates through the shared row evaluator, which reads
//! each operand once. An expression of any other shape evaluates through
//! the same evaluator over the group row. A predicate whose value is
//! neither a boolean nor NULL is SQLSTATE `42804`.

use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::expr::BinaryOp as QBinaryOp;
use nodedb_query::expr::binary::eval_binary_op;
use nodedb_sql::types::filter::{CompareOp, Filter, FilterExpr};
use nodedb_sql::types::query::AggregateExpr;
use nodedb_sql::types_expr::{BinaryOp, SqlExpr, UnaryOp};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::expr_convert::convert_sql_expr;
use crate::query::filter_convert::sql_value_to_value;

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
/// function name because SQL is. A field the row does not hold reads NULL.
fn field_value(
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
    field: &str,
) -> Value {
    if let Some(v) = row.get(field) {
        return (*v).clone();
    }
    agg_map
        .get(field)
        .or_else(|| agg_map.get(&field.to_lowercase()))
        .and_then(|alias| row.get(alias.as_str()))
        .map_or(Value::Null, |v| (*v).clone())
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
    crs: &CrsContext<'_>,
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
            if eval_having_filter(filter, &map, agg_alias_map, crs)? != Truth::True {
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
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    eval_having_expr(&f.expr, row, agg_map, crs)
}

fn eval_having_expr(
    expr: &FilterExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    Ok(match expr {
        FilterExpr::Comparison { field, op, value } => compare_values(
            &field_value(row, agg_map, field.as_str()),
            *op,
            &sql_value_to_value(value)?,
        ),
        FilterExpr::And(filters) => {
            let mut truth = Truth::True;
            for f in filters {
                truth = truth.and(eval_having_filter(f, row, agg_map, crs)?);
            }
            truth
        }
        FilterExpr::Or(filters) => {
            let mut truth = Truth::False;
            for f in filters {
                truth = truth.or(eval_having_filter(f, row, agg_map, crs)?);
            }
            truth
        }
        FilterExpr::Not(f) => eval_having_filter(f, row, agg_map, crs)?.negate(),
        FilterExpr::InList { field, values } => {
            let probe = field_value(row, agg_map, field.as_str());
            let mut truth = Truth::False;
            for v in values {
                truth = truth.or(compare_values(
                    &probe,
                    CompareOp::Eq,
                    &sql_value_to_value(v)?,
                ));
            }
            truth
        }
        FilterExpr::Between { field, low, high } => {
            let probe = field_value(row, agg_map, field.as_str());
            compare_values(&probe, CompareOp::Ge, &sql_value_to_value(low)?).and(compare_values(
                &probe,
                CompareOp::Le,
                &sql_value_to_value(high)?,
            ))
        }
        FilterExpr::IsNull { field } => {
            Truth::of(field_value(row, agg_map, field.as_str()).is_null())
        }
        FilterExpr::IsNotNull { field } => {
            Truth::of(!field_value(row, agg_map, field.as_str()).is_null())
        }
        FilterExpr::Expr(sql_expr) => eval_sql_expr_bool(sql_expr, row, agg_map, crs)?,
    })
}

/// Evaluate a `SqlExpr` to a `Value` against a result row.
///
/// Aggregate function calls (e.g. `SUM(salary)`) are resolved to their alias
/// columns via `agg_map`. An operator applies the shared evaluator to its
/// operands, each evaluated once. Any other shape evaluates over the row.
fn eval_sql_expr_value(
    expr: &SqlExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Value, LiteError> {
    Ok(match expr {
        SqlExpr::Literal(v) => sql_value_to_value(v)?,
        SqlExpr::Column { name, .. } => field_value(row, agg_map, name.as_str()),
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
            match agg_map
                .get(&format!("{func_lower}({field})"))
                .and_then(|alias| row.get(alias.as_str()))
            {
                Some(value) => (*value).clone(),
                None => eval_over_row(expr, row, agg_map, crs)?,
            }
        }
        SqlExpr::BinaryOp { left, op, right } => {
            let lv = eval_sql_expr_value(left, row, agg_map, crs)?;
            let rv = eval_sql_expr_value(right, row, agg_map, crs)?;
            eval_binary_op(&lv, query_binary_op(*op), &rv)?
        }
        _ => eval_over_row(expr, row, agg_map, crs)?,
    })
}

/// `expr` evaluated by the shared row evaluator over the group row. The row
/// holds each aggregate under its output alias and under its canonical key,
/// so a column naming either reads it. A column the row lacks reads NULL.
fn eval_over_row(
    expr: &SqlExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Value, LiteError> {
    let mut fields: HashMap<String, Value> = row
        .iter()
        .map(|(name, value)| ((*name).to_string(), (*value).clone()))
        .collect();
    for (key, alias) in agg_map {
        if let Some(value) = row.get(alias.as_str()) {
            fields
                .entry(key.clone())
                .or_insert_with(|| (*value).clone());
        }
    }
    Ok(convert_sql_expr(expr)?.eval(&Value::Object(fields), crs)?)
}

/// The row evaluator's form of the planner operator `op`.
fn query_binary_op(op: BinaryOp) -> QBinaryOp {
    match op {
        BinaryOp::Add => QBinaryOp::Add,
        BinaryOp::Sub => QBinaryOp::Sub,
        BinaryOp::Mul => QBinaryOp::Mul,
        BinaryOp::Div => QBinaryOp::Div,
        BinaryOp::Mod => QBinaryOp::Mod,
        BinaryOp::Eq => QBinaryOp::Eq,
        BinaryOp::Ne => QBinaryOp::NotEq,
        BinaryOp::Gt => QBinaryOp::Gt,
        BinaryOp::Ge => QBinaryOp::GtEq,
        BinaryOp::Lt => QBinaryOp::Lt,
        BinaryOp::Le => QBinaryOp::LtEq,
        BinaryOp::And => QBinaryOp::And,
        BinaryOp::Or => QBinaryOp::Or,
        BinaryOp::Concat => QBinaryOp::Concat,
        BinaryOp::IsDistinctFrom => QBinaryOp::IsDistinctFrom,
        BinaryOp::IsNotDistinctFrom => QBinaryOp::IsNotDistinctFrom,
    }
}

/// The SQL truth of a predicate value. A value that is neither a boolean
/// nor NULL is SQLSTATE `42804`.
fn truth_of(value: Value) -> Result<Truth, LiteError> {
    match value {
        Value::Bool(b) => Ok(Truth::of(b)),
        Value::Null => Ok(Truth::Unknown),
        other => Err(LiteError::DatatypeMismatch {
            detail: format!(
                "argument of HAVING must be type boolean, not type {}",
                other.type_name()
            ),
        }),
    }
}

/// Evaluate a `SqlExpr` as a predicate.
fn eval_sql_expr_bool(
    expr: &SqlExpr,
    row: &HashMap<&str, &Value>,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    Ok(match expr {
        SqlExpr::BinaryOp { left, op, right } => {
            let cmp_op = match op {
                BinaryOp::And => {
                    return Ok(eval_sql_expr_bool(left, row, agg_map, crs)?
                        .and(eval_sql_expr_bool(right, row, agg_map, crs)?));
                }
                BinaryOp::Or => {
                    return Ok(eval_sql_expr_bool(left, row, agg_map, crs)?
                        .or(eval_sql_expr_bool(right, row, agg_map, crs)?));
                }
                BinaryOp::Eq => CompareOp::Eq,
                BinaryOp::Ne => CompareOp::Ne,
                BinaryOp::Gt => CompareOp::Gt,
                BinaryOp::Ge => CompareOp::Ge,
                BinaryOp::Lt => CompareOp::Lt,
                BinaryOp::Le => CompareOp::Le,
                // A null-safe comparison, or an operator whose value is no
                // truth of its own, takes the value the evaluator gives it.
                BinaryOp::IsDistinctFrom
                | BinaryOp::IsNotDistinctFrom
                | BinaryOp::Add
                | BinaryOp::Sub
                | BinaryOp::Mul
                | BinaryOp::Div
                | BinaryOp::Mod
                | BinaryOp::Concat => {
                    return truth_of(eval_sql_expr_value(expr, row, agg_map, crs)?);
                }
            };
            let lv = eval_sql_expr_value(left, row, agg_map, crs)?;
            let rv = eval_sql_expr_value(right, row, agg_map, crs)?;
            compare_values(&lv, cmp_op, &rv)
        }
        SqlExpr::UnaryOp {
            op: UnaryOp::Not,
            expr: inner,
        } => eval_sql_expr_bool(inner, row, agg_map, crs)?.negate(),
        SqlExpr::IsNull {
            expr: inner,
            negated,
        } => {
            let is_null = eval_sql_expr_value(inner, row, agg_map, crs)?.is_null();
            Truth::of(is_null).negated_if(*negated)
        }
        SqlExpr::InList {
            expr: inner,
            list,
            negated,
        } => {
            let probe = eval_sql_expr_value(inner, row, agg_map, crs)?;
            let mut truth = Truth::False;
            for item in list {
                let item = eval_sql_expr_value(item, row, agg_map, crs)?;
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
            let v = eval_sql_expr_value(inner, row, agg_map, crs)?;
            let lo = eval_sql_expr_value(low, row, agg_map, crs)?;
            let hi = eval_sql_expr_value(high, row, agg_map, crs)?;
            compare_values(&v, CompareOp::Ge, &lo)
                .and(compare_values(&v, CompareOp::Le, &hi))
                .negated_if(*negated)
        }
        _ => truth_of(eval_sql_expr_value(expr, row, agg_map, crs)?)?,
    })
}

/// `left op right` through `Value::sql_order`: numbers of any kind compare
/// by value, instants by time, two strings as bytes. A NULL operand or an
/// incomparable pair is UNKNOWN.
fn compare_values(left: &Value, op: CompareOp, right: &Value) -> Truth {
    let Some(order) = left.sql_order(right) else {
        return Truth::Unknown;
    };
    Truth::of(match op {
        CompareOp::Eq => order == Ordering::Equal,
        CompareOp::Ne => order != Ordering::Equal,
        CompareOp::Gt => order == Ordering::Greater,
        CompareOp::Ge => order != Ordering::Less,
        CompareOp::Lt => order == Ordering::Less,
        CompareOp::Le => order != Ordering::Greater,
    })
}

#[cfg(test)]
mod tests {
    use nodedb_sql::types_expr::SqlValue;

    use super::*;

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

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
        apply_having_result(result, &[having], &HashMap::new(), &crs())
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
    fn a_field_the_group_row_lacks_reads_null() {
        assert!(kept(comparison("absent", CompareOp::Gt, SqlValue::Int(1))).is_empty());
        assert!(
            kept(Filter {
                expr: FilterExpr::Not(Box::new(comparison(
                    "absent",
                    CompareOp::Gt,
                    SqlValue::Int(1)
                ))),
            })
            .is_empty()
        );
        assert_eq!(
            kept(Filter {
                expr: FilterExpr::IsNull {
                    field: "absent".into(),
                },
            }),
            ["g_null", "g5", "g10"]
        );
        let absent_plus_one = Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Column {
                        table: None,
                        name: "absent".into(),
                    }),
                    op: BinaryOp::Add,
                    right: Box::new(SqlExpr::Literal(SqlValue::Int(1))),
                }),
                op: BinaryOp::Gt,
                right: Box::new(SqlExpr::Literal(SqlValue::Int(0))),
            }),
        };
        assert!(kept(absent_plus_one).is_empty());
    }

    #[test]
    fn a_decimal_literal_compares_by_value() {
        let half = rust_decimal::Decimal::new(55, 1);
        assert_eq!(
            kept(comparison("total", CompareOp::Gt, SqlValue::Decimal(half))),
            ["g10"]
        );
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
            let error = apply_having_result(
                result.clone(),
                &[over(op, operand)],
                &HashMap::new(),
                &crs(),
            )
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
        assert!(apply_having_result(result, &[division], &HashMap::new(), &crs()).is_err());
    }

    fn total() -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: "total".into(),
        }
    }

    fn binary(left: SqlExpr, op: BinaryOp, right: SqlExpr) -> Filter {
        Filter {
            expr: FilterExpr::Expr(SqlExpr::BinaryOp {
                left: Box::new(left),
                op,
                right: Box::new(right),
            }),
        }
    }

    #[test]
    fn is_distinct_from_treats_a_null_group_value_as_a_value() {
        let null = || SqlExpr::Literal(SqlValue::Null);
        let five = || SqlExpr::Literal(SqlValue::Int(5));
        assert_eq!(
            kept(binary(total(), BinaryOp::IsDistinctFrom, null())),
            ["g5", "g10"]
        );
        assert_eq!(
            kept(binary(total(), BinaryOp::IsNotDistinctFrom, null())),
            ["g_null"]
        );
        assert_eq!(
            kept(binary(total(), BinaryOp::IsDistinctFrom, five())),
            ["g_null", "g10"]
        );
        assert_eq!(
            kept(binary(total(), BinaryOp::IsNotDistinctFrom, five())),
            ["g5"]
        );
    }

    #[test]
    fn a_scalar_function_over_a_group_value_evaluates() {
        let abs_total = SqlExpr::Function {
            name: "abs".into(),
            args: vec![total()],
            distinct: false,
        };
        assert_eq!(
            kept(binary(
                abs_total,
                BinaryOp::Gt,
                SqlExpr::Literal(SqlValue::Int(6))
            )),
            ["g10"]
        );
    }

    #[test]
    fn a_non_boolean_predicate_is_a_datatype_mismatch() {
        let result = QueryResult {
            columns: vec!["total".into()],
            rows: vec![vec![Value::Integer(10)]],
            rows_affected: 0,
            command: None,
        };
        let sum = binary(total(), BinaryOp::Add, SqlExpr::Literal(SqlValue::Int(1)));
        let error = apply_having_result(result, &[sum], &HashMap::new(), &crs())
            .expect_err("an integer is no truth value");
        assert!(
            matches!(error, LiteError::DatatypeMismatch { .. }),
            "{error}"
        );
    }

    /// Text against a number reads as that number. Text that does not
    /// read, and a bool, are incomparable with a number: the comparison is
    /// UNKNOWN, so neither it nor its negation keeps a group.
    #[test]
    fn a_mixed_kind_comparison_follows_the_sql_order() {
        assert_eq!(
            kept(comparison(
                "total",
                CompareOp::Eq,
                SqlValue::String("5".into())
            )),
            ["g5"]
        );
        for literal in [SqlValue::String("abc".into()), SqlValue::Bool(true)] {
            let eq = || comparison("total", CompareOp::Eq, literal.clone());
            assert!(kept(eq()).is_empty(), "{literal:?}");
            assert!(
                kept(Filter {
                    expr: FilterExpr::Not(Box::new(eq())),
                })
                .is_empty(),
                "{literal:?}"
            );
        }
    }
}
