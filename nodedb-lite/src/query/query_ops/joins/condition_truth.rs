// SPDX-License-Identifier: Apache-2.0
//! Three-valued evaluation of a nested-loop join condition.
//!
//! `x NOT IN (s)` keeps an outer row only when the condition is FALSE for
//! every inner row. A NULL operand, or a pair `Value::sql_order` cannot
//! order, makes a comparison UNKNOWN, and UNKNOWN rejects the row as TRUE
//! does. Delegates to [`ScanFilter::all_truth`], which evaluates every
//! `FilterOp` (including Kleene negation `FilterOp::Not`) in three-valued logic.

use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::ScanFilter;
pub(super) use nodedb_query::truth::Truth;
use nodedb_types::value::Value;

use crate::error::LiteError;

/// The truth of an AND-group of filters over `doc`: FALSE if any filter is
/// FALSE, else UNKNOWN if any is UNKNOWN, else TRUE.
pub(super) fn group_truth(
    group: &[ScanFilter],
    doc: &Value,
    crs: &CrsContext<'_>,
) -> Result<Truth, LiteError> {
    Ok(ScanFilter::all_truth(group, doc, crs)?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_query::scan_filter::FilterOp;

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

    #[test]
    fn not_follows_kleene_three_valued_logic() {
        let row = doc(&[("a", Value::Null), ("b", Value::Integer(1))]);
        let truthy = filter("b", FilterOp::Eq, Value::Integer(1));
        let falsy = filter("b", FilterOp::Eq, Value::Integer(2));
        let unknown = filter("a", FilterOp::Eq, Value::Integer(1));
        let not = |clauses: Vec<Vec<ScanFilter>>| ScanFilter {
            field: String::new(),
            op: FilterOp::Not,
            value: Value::Null,
            clauses,
            expr: None,
        };
        assert_eq!(
            truth(&[not(vec![vec![truthy.clone()]])], &row),
            Truth::False
        );
        assert_eq!(truth(&[not(vec![vec![falsy.clone()]])], &row), Truth::True);
        assert_eq!(
            truth(&[not(vec![vec![unknown.clone()]])], &row),
            Truth::Unknown
        );
        assert_eq!(
            truth(&[not(vec![vec![unknown.clone()], vec![truthy]])], &row),
            Truth::False
        );
        assert_eq!(
            truth(&[not(vec![vec![unknown], vec![falsy]])], &row),
            Truth::Unknown
        );
        assert_eq!(truth(&[not(Vec::new())], &row), Truth::False);
    }
}
