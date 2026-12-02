// SPDX-License-Identifier: Apache-2.0
//! Scalar joins: a WHERE scalar subquery's value on each outer row.
//!
//! The right side is the subquery. A scalar cross join attaches its one
//! right row's value to every left row. Zero right rows attach NULL, so
//! each left row passes alone. More than one right row fails the statement
//! with SQLSTATE `21000`.
//!
//! A scalar left join attaches a correlated subquery's value by key. The
//! right side holds one row per correlation key at most. An outer row with
//! no match attaches NULL, and one with two or more matches fails the
//! statement with SQLSTATE `21000`.

use std::cell::RefCell;
use std::collections::HashMap;

use nodedb_physical::physical_plan::{
    ANTI_NULL_AWARE_CORRELATED_JOIN, SCALAR_CROSS_JOIN, SCALAR_LEFT_JOIN,
};
use nodedb_query::join_match::{JoinBuckets, MatchScratch};
use nodedb_sql::types::JoinType;
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::common::{file_rows, join_key, merge_rows};
use super::emission::JoinEmission;

/// The message of a scalar subquery that returns more than one row.
const MANY_ROWS: &str = "more than one row returned by a subquery used as an expression";

/// The physical join name the executors read for `join_type`.
pub(crate) fn physical_join_type(join_type: JoinType) -> &'static str {
    match join_type {
        JoinType::ScalarCross => SCALAR_CROSS_JOIN,
        JoinType::ScalarLeft => SCALAR_LEFT_JOIN,
        JoinType::AntiNullAwareCorrelated => ANTI_NULL_AWARE_CORRELATED_JOIN,
        JoinType::Inner
        | JoinType::Left
        | JoinType::Right
        | JoinType::Full
        | JoinType::Semi
        | JoinType::Anti
        | JoinType::AntiNullAware
        | JoinType::Cross => join_type.as_str(),
    }
}

/// Whether the physical join name `join_type` is a scalar cross join.
pub(crate) fn is_scalar_cross(join_type: &str) -> bool {
    join_type == SCALAR_CROSS_JOIN
}

/// Whether the physical join name `join_type` is a scalar left join.
pub(super) fn is_scalar_left(join_type: &str) -> bool {
    join_type == SCALAR_LEFT_JOIN
}

/// Whether a join of the physical name `join_type` emits one relation's
/// rows alone: a semi, anti, scalar cross or scalar left join.
pub(crate) fn emits_relation_rows(join_type: &str) -> bool {
    super::null_aware::emits_left_only(join_type)
        || is_scalar_cross(join_type)
        || is_scalar_left(join_type)
}

/// Whether a join of the physical name `join_type` emits a left row that
/// no right row matches: a left, full or anti join, a scalar cross join
/// over an empty scalar side, or a scalar left join.
pub(super) fn emits_unmatched_left(join_type: &str) -> bool {
    matches!(
        join_type,
        "left" | "full" | "anti" | SCALAR_CROSS_JOIN | SCALAR_LEFT_JOIN
    )
}

/// Refuse a scalar side `right` of more than one row when `join_type` is a
/// scalar cross join.
pub(super) fn check_scalar_side(
    join_type: &str,
    right: &[HashMap<String, Value>],
) -> Result<(), LiteError> {
    if is_scalar_cross(join_type) {
        check_scalar_rows(right)?;
    }
    Ok(())
}

/// Refuse the rows `rows` of a scalar subquery when they number more than
/// one. SQLSTATE `21000`.
pub(crate) fn check_scalar_rows(rows: &[HashMap<String, Value>]) -> Result<(), LiteError> {
    if rows.len() > 1 {
        return Err(too_many_rows());
    }
    Ok(())
}

/// The refusal of a scalar subquery that gives one outer row two or more
/// values. SQLSTATE `21000`.
fn too_many_rows() -> LiteError {
    LiteError::CardinalityViolation {
        detail: MANY_ROWS.into(),
    }
}

/// The rows of a correlated scalar subquery by key, under the join match
/// rule. A row with a NULL key files nowhere. The scalar left join and the
/// LATERAL ON test share it.
#[derive(Debug)]
pub(crate) struct ScalarKeyIndex {
    buckets: JoinBuckets,
    /// Probe buffers, reused across probes.
    scratch: RefCell<MatchScratch>,
}

impl ScalarKeyIndex {
    /// The positions of `rows` by their key over `keys`.
    pub(crate) fn build(rows: &[HashMap<String, Value>], keys: &[String]) -> Self {
        Self {
            buckets: file_rows(rows, keys),
            scratch: RefCell::default(),
        }
    }

    /// The one row of `rows` whose key matches `probe` over `probe_keys`.
    /// `None` for no match, a NULL key included. Two or more matches are a
    /// `LiteError::CardinalityViolation`. `rows` are the rows the index was
    /// built from.
    pub(crate) fn matched<'r>(
        &self,
        rows: &'r [HashMap<String, Value>],
        probe: &HashMap<String, Value>,
        probe_keys: &[String],
    ) -> Result<Option<&'r HashMap<String, Value>>, LiteError> {
        let mut scratch = self.scratch.borrow_mut();
        self.buckets
            .matches_into(&join_key(probe, probe_keys), &mut scratch);
        match scratch.hits.as_slice() {
            [] => Ok(None),
            [only] => Ok(rows.get(*only)),
            [_, _, ..] => Err(too_many_rows()),
        }
    }
}

/// Run a scalar left join: emit each probe row with the one build row its
/// key matches, or alone when none does, through `stage`.
///
/// Every probe row counts its key matches before the residual predicate
/// runs. Two or more matches fail the statement. The count runs on past
/// the row cap, so the verdict never depends on where emission stops. A
/// NULL key matches no build row.
pub(super) fn scalar_left_into(
    build: &[HashMap<String, Value>],
    probe: &[HashMap<String, Value>],
    build_keys: &[String],
    probe_keys: &[String],
    right_alias: Option<&str>,
    stage: &mut JoinEmission<'_, '_>,
    emit: &mut impl FnMut(HashMap<String, Value>) -> bool,
) -> Result<(), LiteError> {
    let index = ScalarKeyIndex::build(build, build_keys);
    let mut full = false;
    for left in probe {
        let matched = index.matched(build, left, probe_keys)?;
        if full {
            continue;
        }
        let row = match matched {
            Some(right) => merge_rows(left, right, right_alias),
            None => left.clone(),
        };
        if let Some(row) = stage.accept(row)? {
            full = stage.emit(row, emit)?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::common::hash_join;
    use super::*;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    fn keyed(key: Value) -> HashMap<String, Value> {
        row(&[("k", key)])
    }

    fn value(key: &str, v: i64) -> HashMap<String, Value> {
        row(&[("c", Value::String(key.into())), ("v", Value::Integer(v))])
    }

    fn probe(
        outer: Vec<HashMap<String, Value>>,
        side: Vec<HashMap<String, Value>>,
        limit: usize,
    ) -> Result<Vec<HashMap<String, Value>>, LiteError> {
        hash_join(
            side,
            outer,
            &["c".into()],
            &["k".into()],
            SCALAR_LEFT_JOIN,
            Some("q"),
            limit,
        )
    }

    #[test]
    fn each_outer_row_keeps_its_one_value_or_null() {
        let outer = vec![
            keyed(Value::String("a".into())),
            keyed(Value::String("b".into())),
            keyed(Value::Null),
        ];
        let rows = probe(outer, vec![value("a", 1)], usize::MAX).expect("probe");
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].get("q.v"), Some(&Value::Integer(1)));
        assert_eq!(rows[1].get("q.v"), None);
        assert_eq!(rows[2].get("q.v"), None);
        assert_eq!(rows[2].get("k"), Some(&Value::Null));
    }

    #[test]
    fn two_values_for_one_key_fail_even_past_the_limit() {
        let side = || vec![value("a", 1), value("a", 2), value("b", 3)];
        let outer = vec![
            keyed(Value::String("b".into())),
            keyed(Value::String("a".into())),
        ];
        assert!(matches!(
            probe(outer, side(), 1),
            Err(LiteError::CardinalityViolation { .. })
        ));
        // Two values on a key no outer row reads are no error.
        let rows =
            probe(vec![keyed(Value::String("b".into()))], side(), usize::MAX).expect("probe");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get("q.v"), Some(&Value::Integer(3)));
    }

    /// Keys match under `sql_order`: two build rows that both equal a probe
    /// key are two matches, though their keys differ.
    #[test]
    fn scalar_keys_match_by_sql_order() {
        let side = || {
            vec![
                row(&[("c", Value::String("5".into())), ("v", Value::Integer(1))]),
                row(&[("c", Value::Integer(5)), ("v", Value::Integer(2))]),
                row(&[("c", Value::String("abc".into())), ("v", Value::Integer(3))]),
                row(&[("c", Value::Null), ("v", Value::Integer(4))]),
            ]
        };
        let one = |key: Value| {
            let rows = probe(vec![keyed(key)], side(), usize::MAX).expect("probe");
            rows.first().and_then(|row| row.get("q.v")).cloned()
        };
        assert!(matches!(
            probe(vec![keyed(Value::Integer(5))], side(), usize::MAX),
            Err(LiteError::CardinalityViolation { .. })
        ));
        assert!(matches!(
            probe(vec![keyed(Value::String("5".into()))], side(), usize::MAX),
            Err(LiteError::CardinalityViolation { .. })
        ));
        assert_eq!(one(Value::String("5.0".into())), Some(Value::Integer(2)));
        assert_eq!(one(Value::String("abc".into())), Some(Value::Integer(3)));
        assert_eq!(one(Value::Null), None);
        assert_eq!(one(Value::Float(6.0)), None);
    }

    #[test]
    fn a_scalar_left_join_emits_the_outer_relation_with_its_value() {
        assert!(emits_relation_rows(SCALAR_LEFT_JOIN));
        assert!(emits_relation_rows(ANTI_NULL_AWARE_CORRELATED_JOIN));
        assert!(!super::super::null_aware::emits_left_only(SCALAR_LEFT_JOIN));
        assert_eq!(physical_join_type(JoinType::ScalarLeft), SCALAR_LEFT_JOIN);
        assert_eq!(
            physical_join_type(JoinType::AntiNullAwareCorrelated),
            ANTI_NULL_AWARE_CORRELATED_JOIN
        );
    }
}
