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

use std::borrow::Cow;
use std::cell::OnceCell;
use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::expr::BinaryOp as QBinaryOp;
use nodedb_query::expr::WHOLE_ROW_COLUMN;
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

/// Row field lookup for HAVING evaluation, shared by indexed result rows
/// and borrowed map rows in tests.
trait RowFields {
    fn get_field(&self, field: &str) -> Option<&Value>;
    fn copy_fields_into(&self, out: &mut HashMap<String, Value>);
}

impl RowFields for HashMap<&str, &Value> {
    fn get_field(&self, field: &str) -> Option<&Value> {
        self.get(field).copied()
    }

    fn copy_fields_into(&self, out: &mut HashMap<String, Value>) {
        out.reserve(self.len());
        for (&name, &value) in self {
            out.insert(name.to_string(), value.clone());
        }
    }
}

struct IndexedRow<'a> {
    columns: &'a [String],
    col_index: &'a HashMap<&'a str, usize>,
    values: &'a [Value],
}

impl RowFields for IndexedRow<'_> {
    fn get_field(&self, field: &str) -> Option<&Value> {
        self.col_index
            .get(field)
            .and_then(|&idx| self.values.get(idx))
    }

    fn copy_fields_into(&self, out: &mut HashMap<String, Value>) {
        out.reserve(self.columns.len().min(self.values.len()));
        for (name, value) in self.columns.iter().zip(self.values.iter()) {
            out.insert(name.clone(), value.clone());
        }
    }
}

/// Resolve a HAVING field reference against a result row.
///
/// A plain column hits directly. A canonical aggregate key (`sum(salary)`)
/// does not — the row carries that aggregate under its output alias — so it is
/// resolved through `agg_map` first. Lookup is case-insensitive on the
/// function name because SQL is. A field the row does not hold reads NULL.
fn lookup_field<'a>(
    row: &'a impl RowFields,
    agg_map: &HashMap<String, String>,
    field: &str,
) -> Option<&'a Value> {
    if let Some(v) = row.get_field(field) {
        return Some(v);
    }
    agg_map
        .get(field)
        .or_else(|| agg_map.get(&field.to_lowercase()))
        .and_then(|alias| row.get_field(alias.as_str()))
}

const NULL_VALUE: Value = Value::Null;

fn field_ref<'a>(
    row: &'a impl RowFields,
    agg_map: &HashMap<String, String>,
    field: &str,
) -> &'a Value {
    lookup_field(row, agg_map, field).unwrap_or(&NULL_VALUE)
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
    let col_index: HashMap<&str, usize> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| (c.as_str(), i))
        .collect();
    let mut kept = Vec::with_capacity(rows.len());
    for row in rows {
        let indexed = IndexedRow {
            columns: &columns,
            col_index: &col_index,
            values: &row,
        };
        let mut keep = true;
        for filter in having {
            if eval_having_filter(filter, &indexed, agg_alias_map, crs)? != Truth::True {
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
    row: &impl RowFields,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    eval_having_expr(&f.expr, row, agg_map, crs)
}

fn eval_having_expr(
    expr: &FilterExpr,
    row: &impl RowFields,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    Ok(match expr {
        FilterExpr::Comparison { field, op, value } => compare_values(
            field_ref(row, agg_map, field.as_str()),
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
            let probe = field_ref(row, agg_map, field.as_str());
            let mut truth = Truth::False;
            for v in values {
                truth = truth.or(compare_values(
                    probe,
                    CompareOp::Eq,
                    &sql_value_to_value(v)?,
                ));
            }
            truth
        }
        FilterExpr::Between { field, low, high } => {
            let probe = field_ref(row, agg_map, field.as_str());
            compare_values(probe, CompareOp::Ge, &sql_value_to_value(low)?).and(compare_values(
                probe,
                CompareOp::Le,
                &sql_value_to_value(high)?,
            ))
        }
        FilterExpr::IsNull { field } => {
            Truth::of(field_ref(row, agg_map, field.as_str()).is_null())
        }
        FilterExpr::IsNotNull { field } => {
            Truth::of(!field_ref(row, agg_map, field.as_str()).is_null())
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
    row: &impl RowFields,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Value, LiteError> {
    Ok(match expr {
        SqlExpr::Literal(v) => sql_value_to_value(v)?,
        SqlExpr::Column { name, .. } => field_ref(row, agg_map, name.as_str()).clone(),
        SqlExpr::Function { name, args, .. } => {
            let func_lower = name.to_lowercase();
            let field: Cow<'_, str> = match args.first() {
                Some(SqlExpr::Column { name, .. }) => Cow::Borrowed(name.as_str()),
                Some(SqlExpr::Wildcard) => Cow::Borrowed("*"),
                Some(other) => Cow::Owned(format!("{other:?}")),
                None => Cow::Borrowed(""),
            };
            match agg_map
                .get(&format!("{func_lower}({field})"))
                .and_then(|alias| row.get_field(alias.as_str()))
            {
                Some(value) => value.clone(),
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

fn materialize_having_row(row: &impl RowFields, agg_map: &HashMap<String, String>) -> Value {
    let mut fields = HashMap::new();
    row.copy_fields_into(&mut fields);
    for (key, alias) in agg_map {
        if let Some(value) = row.get_field(alias.as_str()) {
            fields.entry(key.clone()).or_insert_with(|| value.clone());
        }
    }
    Value::Object(fields)
}

/// `expr` evaluated by the shared row evaluator over the group row. The row
/// holds each aggregate under its output alias and under its canonical key,
/// so a column naming either reads it. A column the row lacks reads NULL.
fn eval_over_row(
    expr: &SqlExpr,
    row: &impl RowFields,
    agg_map: &HashMap<String, String>,
    crs: &CrsContext<'_>,
) -> Result<Value, LiteError> {
    let whole = OnceCell::new();
    let lookup = |field: &str| {
        if field == WHOLE_ROW_COLUMN {
            let obj = whole.get_or_init(|| materialize_having_row(row, agg_map));
            return Some(Cow::Borrowed(obj));
        }
        lookup_field(row, agg_map, field).map(Cow::Borrowed)
    };
    Ok(convert_sql_expr(expr)?.eval_with(&lookup, crs)?)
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
    row: &impl RowFields,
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
#[path = "having_eval_tests.rs"]
mod tests;
