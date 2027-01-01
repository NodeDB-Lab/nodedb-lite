// SPDX-License-Identifier: Apache-2.0
//! SQL null-aware anti join: `x NOT IN (subquery)`.
//!
//! The build side is the subquery, the probe side the outer rows. A probe
//! row is kept exactly when `x NOT IN (s)` is TRUE:
//! - An empty `s` keeps every probe row, NULL keys included.
//! - A NULL key in a non-empty `s` keeps no probe row.
//! - A NULL probe key over a non-empty `s` is not kept.
//! - Otherwise a probe row is kept when no build row possibly equals it.
//!
//! A key pair is equal when `Value::sql_order` orders it `Equal`. A composite
//! key compares row-wise. For a probe tuple `p` and a build tuple `b`,
//! `p = b` is TRUE when every pair orders `Equal`, FALSE when some pair
//! orders unequal, and UNKNOWN otherwise. A NULL or incomparable pair, such
//! as `5` against `true`, is UNKNOWN and drops the row. The rule lives in
//! [`NotInIndex`]. Origin's executor applies the same rule.
//!
//! A residual ON predicate decides per pair: the build rows whose keys match
//! the probe keys are the candidates, and the residual decides each one.

use std::cell::RefCell;
use std::collections::HashMap;

use nodedb_physical::physical_plan::ANTI_NULL_AWARE_CORRELATED_JOIN;
use nodedb_query::join_match::{JoinBuckets, MatchScratch, NotInIndex};
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::common::{file_rows, join_key, merge_rows};
use super::emission::JoinEmission;

/// The physical join name of a null-aware anti join.
pub(super) const NULL_AWARE_ANTI: &str = "anti_null_aware";

/// Whether `join_type` emits only left rows: a semi or an anti join, the
/// correlated `NOT IN` join included.
pub(crate) fn emits_left_only(join_type: &str) -> bool {
    matches!(
        join_type,
        "semi" | "anti" | NULL_AWARE_ANTI | ANTI_NULL_AWARE_CORRELATED_JOIN
    )
}

/// What the build side of a `NOT IN` decides for every probe row.
pub(crate) enum NotInBuild {
    /// The build side is empty: every probe row is kept.
    Empty,
    /// A single-column key with a NULL in a non-empty build side: no probe
    /// row is kept.
    RejectsAll,
    /// No residual predicate: SQL row comparison over every build tuple.
    Compared(NotInIndex),
    /// A residual predicate: the build rows by key, and buffers reused
    /// across probes. The residual decides each matching build row.
    Residual(JoinBuckets, RefCell<MatchScratch>),
}

impl NotInBuild {
    /// The `NOT IN` build side of `build` over `build_keys`. `residual`
    /// tells whether the join carries a residual ON predicate. Without one,
    /// more than 64 key columns is a `LiteError::DataException`.
    pub(crate) fn new(
        build: &[HashMap<String, Value>],
        build_keys: &[String],
        residual: bool,
    ) -> Result<Self, LiteError> {
        if build.is_empty() {
            return Ok(Self::Empty);
        }
        let single_with_null = build_keys.len() == 1
            && build.iter().any(|row| {
                join_key(row, build_keys)
                    .iter()
                    .any(|value| matches!(value, Value::Null))
            });
        if single_with_null {
            return Ok(Self::RejectsAll);
        }
        if residual {
            return Ok(Self::Residual(
                file_rows(build, build_keys),
                RefCell::default(),
            ));
        }
        let mut index = NotInIndex::new(build_keys.len())?;
        for (id, row) in build.iter().enumerate() {
            index.insert(id, join_key(row, build_keys));
        }
        Ok(Self::Compared(index))
    }

    /// Whether `x NOT IN (s)` is TRUE for the probe row `probe`. With a
    /// residual, `matched` gets the build rows whose keys match the probe
    /// keys and decides whether the residual accepts any of them.
    pub(crate) fn keeps(
        &self,
        probe: &HashMap<String, Value>,
        probe_keys: &[String],
        matched: impl FnOnce(&[usize]) -> Result<bool, LiteError>,
    ) -> Result<bool, LiteError> {
        match self {
            Self::Empty => Ok(true),
            Self::RejectsAll => Ok(false),
            Self::Compared(index) => Ok(!index.possibly_matches(&join_key(probe, probe_keys))),
            Self::Residual(buckets, scratch) => {
                let values = join_key(probe, probe_keys);
                // `NULL NOT IN (s)` is UNKNOWN for a non-empty `s`.
                if values.iter().any(|value| matches!(value, Value::Null)) {
                    return Ok(false);
                }
                let mut scratch = scratch.borrow_mut();
                buckets.matches_into(&values, &mut scratch);
                Ok(!matched(&scratch.hits)?)
            }
        }
    }
}

/// Run a `NOT IN` hash join: emit each probe row `x NOT IN (build)` keeps,
/// through `stage`. With a residual predicate, a match counts only when the
/// residual accepts the merged row.
pub(super) fn hash_join_into(
    build: &[HashMap<String, Value>],
    probe: &[HashMap<String, Value>],
    build_keys: &[String],
    probe_keys: &[String],
    right_alias: Option<&str>,
    stage: &mut JoinEmission<'_, '_>,
    emit: &mut impl FnMut(HashMap<String, Value>) -> bool,
) -> Result<(), LiteError> {
    let decided = NotInBuild::new(build, build_keys, stage.has_residual())?;
    if matches!(decided, NotInBuild::RejectsAll) {
        return Ok(());
    }
    for left in probe {
        let keeps = decided.keeps(left, probe_keys, |indices| {
            for &index in indices {
                let Some(right) = build.get(index) else {
                    continue;
                };
                if stage
                    .accept(merge_rows(left, right, right_alias))?
                    .is_some()
                {
                    return Ok(true);
                }
            }
            Ok(false)
        })?;
        if keeps && stage.emit(left.clone(), emit)? {
            return Ok(());
        }
    }
    Ok(())
}

/// The left rows `x NOT IN (right)` keeps, in left order, at most `limit`.
/// No residual predicate applies.
pub(super) fn not_in_rows(
    left: &[HashMap<String, Value>],
    right: &[HashMap<String, Value>],
    left_keys: &[String],
    right_keys: &[String],
    limit: usize,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let decided = NotInBuild::new(right, right_keys, false)?;
    let mut kept = Vec::new();
    for row in left {
        if kept.len() >= limit {
            break;
        }
        if decided.keeps(row, left_keys, |indices| Ok(!indices.is_empty()))? {
            kept.push(row.clone());
        }
    }
    Ok(kept)
}

#[cfg(test)]
mod tests {
    use nodedb_crs::CrsContext;
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};

    use super::super::spec::JoinSpec;
    use super::*;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn keys(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| name.to_string()).collect()
    }

    fn outer() -> Vec<HashMap<String, Value>> {
        vec![
            row(&[("x", Value::Integer(1))]),
            row(&[("x", Value::Integer(2))]),
            row(&[("x", Value::Null)]),
        ]
    }

    fn kept(right: &[HashMap<String, Value>]) -> usize {
        not_in_rows(&outer(), right, &keys(&["x"]), &keys(&["y"]), usize::MAX)
            .expect("not in")
            .len()
    }

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    #[test]
    fn not_in_follows_sql_null_semantics() {
        let plain = [row(&[("y", Value::Integer(1))])];
        assert_eq!(kept(&plain), 1, "only 2 passes: 1 matches, NULL is unknown");
        let with_null = [row(&[("y", Value::Integer(1))]), row(&[("y", Value::Null)])];
        assert_eq!(kept(&with_null), 0, "a NULL in the subquery rejects all");
        let missing = [row(&[("other", Value::Integer(9))])];
        assert_eq!(kept(&missing), 0, "a missing key reads as NULL");
        assert_eq!(kept(&[]), 3, "an empty subquery keeps every row");
    }

    #[test]
    fn a_composite_not_in_compares_row_wise() {
        let left = vec![
            row(&[("a", Value::Integer(1)), ("b", Value::Null)]),
            row(&[("a", Value::Integer(2)), ("b", Value::Integer(3))]),
            row(&[("a", Value::Integer(4)), ("b", Value::Integer(5))]),
        ];
        let right = vec![
            row(&[("c", Value::Integer(1)), ("d", Value::Integer(9))]),
            row(&[("c", Value::Null), ("d", Value::Integer(3))]),
        ];
        let kept =
            not_in_rows(&left, &right, &keys(&["a", "b"]), &keys(&["c", "d"]), 10).expect("not in");
        assert_eq!(
            kept,
            vec![row(&[("a", Value::Integer(4)), ("b", Value::Integer(5))])],
            "(1, NULL) possibly equals (1, 9), (2, 3) possibly equals (NULL, 3)"
        );
    }

    /// The fixture values of the join match rule, NULL aside: `'5'`, 5,
    /// 5.0, `'5.0'`, `'abc'`.
    fn fixture_probes() -> Vec<HashMap<String, Value>> {
        [
            text("5"),
            Value::Integer(5),
            Value::Float(5.0),
            text("5.0"),
            text("abc"),
        ]
        .into_iter()
        .map(|x| row(&[("x", x)]))
        .collect()
    }

    /// The probe values `NOT IN` keeps against a build side of `set`.
    fn kept_values(set: &[Value]) -> Vec<Value> {
        let right: Vec<_> = set.iter().map(|y| row(&[("y", y.clone())])).collect();
        not_in_rows(
            &fixture_probes(),
            &right,
            &keys(&["x"]),
            &keys(&["y"]),
            usize::MAX,
        )
        .expect("not in")
        .into_iter()
        .filter_map(|mut kept| kept.remove("x"))
        .collect()
    }

    /// Without a residual, a probe is dropped by an equal build value and by
    /// an incomparable one.
    #[test]
    fn not_in_without_residual_drops_equal_and_incomparable_values() {
        assert_eq!(
            kept_values(&[text("5")]),
            vec![text("5.0"), text("abc")],
            "'5' is incomparable with 5 and 5.0, and '5' <> '5.0' and 'abc' as text"
        );
        assert_eq!(
            kept_values(&[Value::Integer(5)]),
            Vec::<Value>::new(),
            "5 and 5.0 equal 5, and text is incomparable with 5"
        );
        assert_eq!(
            kept_values(&[Value::Bool(true)]),
            Vec::<Value>::new(),
            "text or a number against true is unknown"
        );
        assert_eq!(
            kept_values(&[Value::Integer(7)]),
            vec![Value::Integer(5), Value::Float(5.0)],
            "each number differs from 7, and text is incomparable with 7"
        );
    }

    /// Without a residual, more than 64 key columns is a data exception.
    #[test]
    fn not_in_over_64_key_columns_is_a_data_exception() {
        let names: Vec<String> = (0..65).map(|i| format!("c{i}")).collect();
        let right = vec![row(&[("c0", Value::Integer(1))])];
        let result = not_in_rows(&right, &right, &names, &names, usize::MAX);
        assert!(matches!(result, Err(LiteError::DataException { .. })));
    }

    /// The fixture probes and a NULL probe that a `NOT IN` hash join
    /// against `set` keeps, under the residual predicate `residual`.
    fn residual_kept(set: Vec<HashMap<String, Value>>, residual: ScanFilter) -> Vec<Value> {
        let crs = CrsContext::builtin_only();
        let spec = JoinSpec {
            join_type: NULL_AWARE_ANTI,
            limit: usize::MAX,
            residual: Some(&residual),
            ..Default::default()
        };
        let mut stage = JoinEmission::new(&spec, &crs, &[], None);
        let mut probes = fixture_probes();
        probes.push(row(&[("x", Value::Null)]));
        let mut out = Vec::new();
        hash_join_into(
            &set,
            &probes,
            &keys(&["y"]),
            &keys(&["x"]),
            None,
            &mut stage,
            &mut |kept| {
                out.push(kept);
                false
            },
        )
        .expect("join");
        out.into_iter()
            .filter_map(|mut kept| kept.remove("x"))
            .collect()
    }

    fn tag_is(tag: &str) -> ScanFilter {
        ScanFilter {
            field: "tag".into(),
            op: FilterOp::Eq,
            value: text(tag),
            clauses: Vec::new(),
            expr: None,
        }
    }

    /// With a residual, the matching build rows are the candidates and the
    /// residual decides each one. A NULL probe over a non-empty build side
    /// is dropped.
    #[test]
    fn not_in_with_residual_lets_the_residual_decide_each_match() {
        let set = || vec![row(&[("y", text("5")), ("tag", text("a"))])];
        assert_eq!(
            residual_kept(set(), tag_is("a")),
            vec![
                Value::Integer(5),
                Value::Float(5.0),
                text("5.0"),
                text("abc")
            ],
            "the residual accepts '5', so its exact match drops"
        );
        assert_eq!(
            residual_kept(set(), tag_is("b")),
            vec![
                text("5"),
                Value::Integer(5),
                Value::Float(5.0),
                text("5.0"),
                text("abc")
            ],
            "the residual rejects every pair, so only the NULL probe drops"
        );
        assert!(
            residual_kept(
                vec![row(&[("y", Value::Null), ("tag", text("a"))])],
                tag_is("a")
            )
            .is_empty(),
            "a NULL in a single-column build side rejects every probe"
        );
    }
}
