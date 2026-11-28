// SPDX-License-Identifier: Apache-2.0
//! Three-valued evaluation of a nested-loop join condition.
//!
//! `x NOT IN (s)` keeps an outer row only when the condition is FALSE for
//! every inner row. A NULL operand, or a pair `Value::sql_order` cannot
//! order, makes a comparison UNKNOWN, and UNKNOWN rejects the row as TRUE
//! does. `ScanFilter::matches_value` folds UNKNOWN
//! into FALSE, so this module decides UNKNOWN first and defers to it for
//! the definite cases.

use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::value::Value;

use crate::error::LiteError;

/// The SQL truth value of a condition over one row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    fn from_bool(matched: bool) -> Self {
        if matched { Self::True } else { Self::False }
    }
}

/// The truth of an AND-group of filters over `doc`: FALSE if any filter is
/// FALSE, else UNKNOWN if any is UNKNOWN, else TRUE.
pub(super) fn group_truth(
    group: &[ScanFilter],
    doc: &Value,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    let mut truth = Truth::True;
    for filter in group {
        match filter_truth(filter, doc, crs)? {
            Truth::False => return Ok(Truth::False),
            Truth::Unknown => truth = Truth::Unknown,
            Truth::True => {}
        }
    }
    Ok(truth)
}

fn filter_truth(
    filter: &ScanFilter,
    doc: &Value,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    match filter.op {
        // These read NULL as a definite answer.
        FilterOp::MatchAll
        | FilterOp::Exists
        | FilterOp::NotExists
        | FilterOp::IsNull
        | FilterOp::IsNotNull => return Ok(Truth::from_bool(filter.matches_value(doc, crs)?)),
        FilterOp::Or => {
            let mut truth = Truth::False;
            for clause in &filter.clauses {
                match group_truth(clause, doc, crs)? {
                    Truth::True => return Ok(Truth::True),
                    Truth::Unknown => truth = Truth::Unknown,
                    Truth::False => {}
                }
            }
            return Ok(truth);
        }
        FilterOp::Expr => {
            return Ok(match &filter.expr {
                Some(expr) => match expr.eval(doc, crs)? {
                    Value::Null => Truth::Unknown,
                    value => Truth::from_bool(nodedb_query::value_ops::is_truthy(&value)),
                },
                None => Truth::False,
            });
        }
        FilterOp::Eq
        | FilterOp::Ne
        | FilterOp::Gt
        | FilterOp::Gte
        | FilterOp::Lt
        | FilterOp::Lte
        | FilterOp::Contains
        | FilterOp::Like
        | FilterOp::NotLike
        | FilterOp::Ilike
        | FilterOp::NotIlike
        | FilterOp::In
        | FilterOp::NotIn
        | FilterOp::ArrayContains
        | FilterOp::ArrayContainsAll
        | FilterOp::ArrayOverlap
        | FilterOp::GtColumn
        | FilterOp::GteColumn
        | FilterOp::LtColumn
        | FilterOp::LteColumn
        | FilterOp::EqColumn
        | FilterOp::NeColumn => {}
    }
    let Some(field_value) = field(doc, &filter.field).filter(|value| !value.is_null()) else {
        return Ok(Truth::Unknown);
    };
    let matched = filter.matches_value(doc, crs)?;
    let truth = match filter.op {
        // `Value::sql_order` decides each comparison. A NULL or an
        // incomparable pair has no order, so the comparison is UNKNOWN.
        FilterOp::Eq
        | FilterOp::Ne
        | FilterOp::Gt
        | FilterOp::Gte
        | FilterOp::Lt
        | FilterOp::Lte => ordered_truth(field_value.sql_order(&filter.value), matched),
        FilterOp::GtColumn
        | FilterOp::GteColumn
        | FilterOp::LtColumn
        | FilterOp::LteColumn
        | FilterOp::EqColumn
        | FilterOp::NeColumn => match &filter.value {
            Value::String(other) => ordered_truth(
                field(doc, other).and_then(|right| field_value.sql_order(right)),
                matched,
            ),
            _ => Truth::from_bool(matched),
        },
        FilterOp::In | FilterOp::NotIn => match in_list_truth(field_value, &filter.value) {
            Some(in_truth) if filter.op == FilterOp::In => in_truth,
            Some(Truth::True) => Truth::False,
            Some(Truth::False) => Truth::True,
            Some(Truth::Unknown) => Truth::Unknown,
            None => Truth::from_bool(matched),
        },
        _ if filter.value.is_null() => Truth::Unknown,
        _ => Truth::from_bool(matched),
    };
    Ok(truth)
}

/// The truth of a comparison whose operands are in `order`: UNKNOWN when
/// the pair has no order, else what the filter decided.
fn ordered_truth(order: Option<Ordering>, matched: bool) -> Truth {
    match order {
        Some(_) => Truth::from_bool(matched),
        None => Truth::Unknown,
    }
}

/// The truth of `field IN (list)`: TRUE when an item equals the field under
/// `Value::sql_order`, else UNKNOWN when an item has no order against it
/// (NULL or an incomparable kind), else FALSE. `None` when `list` is no
/// array.
fn in_list_truth(field: &Value, list: &Value) -> Option<Truth> {
    let mut truth = Truth::False;
    for item in list.as_array_iter()? {
        match field.sql_order(item) {
            Some(Ordering::Equal) => return Some(Truth::True),
            Some(_) => {}
            None => truth = Truth::Unknown,
        }
    }
    Some(truth)
}

/// The field `name` of `doc`. A bare name also reaches a qualified field
/// (`amount` reads `orders.amount`); the smallest such key wins, as in
/// `ScanFilter::matches_value`.
fn field<'a>(doc: &'a Value, name: &str) -> Option<&'a Value> {
    let Value::Object(map) = doc else {
        return None;
    };
    map.get(name).or_else(|| by_suffix(map, name))
}

fn by_suffix<'a>(map: &'a HashMap<String, Value>, name: &str) -> Option<&'a Value> {
    if name.is_empty() || name.contains('.') {
        return None;
    }
    map.iter()
        .filter(|(key, _)| {
            key.strip_suffix(name)
                .is_some_and(|qualifier| qualifier.ends_with('.') && qualifier.len() > 1)
        })
        .min_by(|(a, _), (b, _)| a.cmp(b))
        .map(|(_, value)| value)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn doc(fields: &[(&str, Value)]) -> Value {
        Value::Object(
            fields
                .iter()
                .map(|(k, v)| ((*k).to_string(), v.clone()))
                .collect(),
        )
    }

    fn filter(field: &str, op: FilterOp, value: Value) -> ScanFilter {
        ScanFilter {
            field: field.into(),
            op,
            value,
            clauses: Vec::new(),
            expr: None,
        }
    }

    fn truth(filters: &[ScanFilter], row: &Value) -> Truth {
        group_truth(filters, row, &CrsContext::builtin_only()).expect("truth")
    }

    #[test]
    fn a_null_operand_is_unknown() {
        let eq = [filter(
            "l.id",
            FilterOp::EqColumn,
            Value::String("r.id".into()),
        )];
        let both = doc(&[("l.id", Value::Integer(1)), ("r.id", Value::Integer(1))]);
        let other = doc(&[("l.id", Value::Integer(1)), ("r.id", Value::Integer(2))]);
        let null_left = doc(&[("l.id", Value::Null), ("r.id", Value::Integer(1))]);
        let null_right = doc(&[("l.id", Value::Integer(1)), ("r.id", Value::Null)]);
        assert_eq!(truth(&eq, &both), Truth::True);
        assert_eq!(truth(&eq, &other), Truth::False);
        assert_eq!(truth(&eq, &null_left), Truth::Unknown);
        assert_eq!(truth(&eq, &null_right), Truth::Unknown);
        let ne = [filter("l.id", FilterOp::Ne, Value::Integer(1))];
        assert_eq!(truth(&ne, &null_left), Truth::Unknown);
    }

    #[test]
    fn and_or_follow_three_valued_logic() {
        let row = doc(&[("a", Value::Null), ("b", Value::Integer(1))]);
        let unknown = filter("a", FilterOp::Eq, Value::Integer(1));
        let falsy = filter("b", FilterOp::Eq, Value::Integer(2));
        let truthy = filter("b", FilterOp::Eq, Value::Integer(1));
        assert_eq!(truth(&[unknown.clone(), falsy.clone()], &row), Truth::False);
        assert_eq!(
            truth(&[unknown.clone(), truthy.clone()], &row),
            Truth::Unknown
        );
        let or = |a: &ScanFilter, b: &ScanFilter| ScanFilter {
            field: String::new(),
            op: FilterOp::Or,
            value: Value::Null,
            clauses: vec![vec![a.clone()], vec![b.clone()]],
            expr: None,
        };
        assert_eq!(truth(&[or(&unknown, &falsy)], &row), Truth::Unknown);
        assert_eq!(truth(&[or(&unknown, &truthy)], &row), Truth::True);
        let is_null = filter("a", FilterOp::IsNull, Value::Null);
        assert_eq!(truth(&[is_null], &row), Truth::True);
    }

    #[test]
    fn a_null_list_item_is_unknown_without_a_match() {
        let row = doc(&[("a", Value::Integer(1))]);
        let list = |items: Vec<Value>| Value::Array(items);
        let in_null = filter(
            "a",
            FilterOp::In,
            list(vec![Value::Integer(2), Value::Null]),
        );
        let in_hit = filter(
            "a",
            FilterOp::In,
            list(vec![Value::Integer(1), Value::Null]),
        );
        let not_in_null = filter(
            "a",
            FilterOp::NotIn,
            list(vec![Value::Integer(2), Value::Null]),
        );
        let not_in_hit = filter(
            "a",
            FilterOp::NotIn,
            list(vec![Value::Integer(1), Value::Null]),
        );
        assert_eq!(truth(&[in_null], &row), Truth::Unknown);
        assert_eq!(truth(&[in_hit], &row), Truth::True);
        assert_eq!(truth(&[not_in_null], &row), Truth::Unknown);
        assert_eq!(truth(&[not_in_hit], &row), Truth::False);
    }

    /// A bool and a number, or text that reads as no number and a number,
    /// have no order: the comparison is UNKNOWN, never FALSE.
    #[test]
    fn an_incomparable_pair_is_unknown() {
        let row = doc(&[
            ("flag", Value::Bool(true)),
            ("name", Value::String("abc".into())),
            ("n", Value::Integer(1)),
        ]);
        for op in [FilterOp::Eq, FilterOp::Ne, FilterOp::Gt, FilterOp::Lte] {
            assert_eq!(
                truth(&[filter("flag", op, Value::Integer(1))], &row),
                Truth::Unknown
            );
            assert_eq!(
                truth(&[filter("name", op, Value::Integer(1))], &row),
                Truth::Unknown
            );
        }
        let column = filter("flag", FilterOp::EqColumn, Value::String("n".into()));
        assert_eq!(truth(&[column], &row), Truth::Unknown);
        let list = Value::Array(vec![Value::Integer(2), Value::String("abc".into())]);
        assert_eq!(
            truth(&[filter("n", FilterOp::NotIn, list.clone())], &row),
            Truth::Unknown
        );
        assert_eq!(
            truth(&[filter("n", FilterOp::In, list)], &row),
            Truth::Unknown
        );
        let hit = Value::Array(vec![Value::Bool(false), Value::Integer(1)]);
        assert_eq!(
            truth(&[filter("n", FilterOp::NotIn, hit)], &row),
            Truth::False
        );
    }
}
