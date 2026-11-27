// SPDX-License-Identifier: Apache-2.0
//! SQL null-aware anti join: `x NOT IN (subquery)`.
//!
//! The build side is the subquery, the probe side the outer rows. A probe
//! row is kept exactly when `x NOT IN (s)` is TRUE:
//! - an empty `s` keeps every probe row, NULL keys included;
//! - a NULL key in a non-empty `s` keeps no probe row;
//! - a NULL probe key over a non-empty `s` is not kept;
//! - otherwise a probe row is kept when no build row equals it.
//!
//! A composite key compares row-wise. For a probe tuple `p` and a build
//! tuple `b`, `p = b` is TRUE when every component pair is equal, FALSE when
//! some pair of non-NULL components differs, and UNKNOWN otherwise. So `p`
//! is rejected exactly when some `b` agrees with it on every component that
//! is non-NULL in both: `b` possibly matches `p`. Origin's executor applies
//! the same rule.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_plan::ANTI_NULL_AWARE_CORRELATED_JOIN;
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::common::{encoded_join_key, join_key, merge_rows};
use super::emission::JoinEmission;

/// The physical join name of a null-aware anti join.
pub(super) const NULL_AWARE_ANTI: &str = "anti_null_aware";

/// The most key columns a composite `NOT IN` compares: one bit per column.
const MAX_KEY_COLUMNS: usize = 64;

/// Whether `join_type` emits only left rows: a semi or an anti join, the
/// correlated `NOT IN` join included.
pub(crate) fn emits_left_only(join_type: &str) -> bool {
    matches!(
        join_type,
        "semi" | "anti" | NULL_AWARE_ANTI | ANTI_NULL_AWARE_CORRELATED_JOIN
    )
}

/// One key tuple: the encoded identity of each component, `None` for NULL
/// or missing.
#[derive(Debug, Clone, PartialEq, Eq)]
struct KeyTuple {
    components: Vec<Option<Vec<u8>>>,
}

impl KeyTuple {
    fn of_row(row: &HashMap<String, Value>, keys: &[String]) -> Result<Self, LiteError> {
        if keys.len() > MAX_KEY_COLUMNS {
            return Err(LiteError::ProgramLimitExceeded {
                detail: format!(
                    "NOT IN compares at most {MAX_KEY_COLUMNS} key columns, got {}",
                    keys.len()
                ),
            });
        }
        let components = join_key(row, keys)
            .into_iter()
            .map(|value| match value {
                Value::Null => Ok(None),
                value => zerompk::to_msgpack_vec(&value).map(Some).map_err(|error| {
                    LiteError::Serialization {
                        detail: format!("encode NOT IN key: {error}"),
                    }
                }),
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        Ok(Self { components })
    }

    fn null_mask(&self) -> u64 {
        self.components
            .iter()
            .enumerate()
            .filter(|(_, component)| component.is_none())
            .fold(0, |mask, (i, _)| mask | (1 << i))
    }

    fn full_mask(&self) -> u64 {
        match self.components.len() {
            MAX_KEY_COLUMNS => u64::MAX,
            n => (1 << n) - 1,
        }
    }

    /// The components `mask` selects, each length-prefixed, in position
    /// order. Every selected component is non-NULL.
    fn projection(&self, mask: u64) -> Vec<u8> {
        let mut out = Vec::new();
        for (i, component) in self.components.iter().enumerate() {
            if mask & (1 << i) != 0 {
                let bytes = component.as_deref().unwrap_or_default();
                out.extend_from_slice(&(bytes.len() as u64).to_be_bytes());
                out.extend_from_slice(bytes);
            }
        }
        out
    }
}

/// Build tuples grouped by NULL pattern. For a probe with NULL pattern `mp`
/// and a group with pattern `mb`, the compared components are those
/// non-NULL in both. The projection set of one `(mb, compared)` pair is
/// built on first use, so a probe costs one lookup per build NULL pattern.
#[derive(Debug, Default)]
pub(crate) struct PossibleMatchIndex {
    groups: HashMap<u64, Vec<KeyTuple>>,
    projections: RefCell<ProjectionCache>,
}

/// The encoded projections of the build tuples, keyed by the build NULL
/// pattern and the compared components.
type ProjectionCache = HashMap<(u64, u64), HashSet<Vec<u8>>>;

impl PossibleMatchIndex {
    fn insert(&mut self, tuple: KeyTuple) {
        self.projections.get_mut().clear();
        self.groups
            .entry(tuple.null_mask())
            .or_default()
            .push(tuple);
    }

    fn possibly_matches(&self, probe: &KeyTuple) -> bool {
        let probe_nulls = probe.null_mask();
        let full = probe.full_mask();
        let mut projections = self.projections.borrow_mut();
        for (&build_nulls, tuples) in &self.groups {
            let compared = full & !build_nulls & !probe_nulls;
            if compared == 0 {
                return true;
            }
            let set = projections
                .entry((build_nulls, compared))
                .or_insert_with(|| tuples.iter().map(|t| t.projection(compared)).collect());
            if set.contains(&probe.projection(compared)) {
                return true;
            }
        }
        false
    }
}

/// What the build side of a `NOT IN` decides for every probe row.
pub(crate) enum NotInBuild {
    /// The build side is empty: every probe row is kept.
    Empty,
    /// A single-column key with a NULL in a non-empty build side: no probe
    /// row is kept.
    RejectsAll,
    /// A single-column key: the build rows by encoded key.
    Single(HashMap<Vec<u8>, Vec<usize>>),
    /// A composite key, compared row-wise.
    Composite(PossibleMatchIndex),
}

impl NotInBuild {
    pub(crate) fn new(
        build: &[HashMap<String, Value>],
        build_keys: &[String],
    ) -> Result<Self, LiteError> {
        if build.is_empty() {
            return Ok(Self::Empty);
        }
        if build_keys.len() > 1 {
            let mut index = PossibleMatchIndex::default();
            for row in build {
                index.insert(KeyTuple::of_row(row, build_keys)?);
            }
            return Ok(Self::Composite(index));
        }
        let mut buckets: HashMap<Vec<u8>, Vec<usize>> = HashMap::new();
        for (index, row) in build.iter().enumerate() {
            match encoded_join_key(row, build_keys)? {
                Some(key) => buckets.entry(key).or_default().push(index),
                None => return Ok(Self::RejectsAll),
            }
        }
        Ok(Self::Single(buckets))
    }

    /// Whether `x NOT IN (s)` is TRUE for the probe row `probe`.
    /// `matched` decides whether any of the build rows with an equal
    /// single-column key matches, the join's residual predicate included.
    pub(crate) fn keeps(
        &self,
        probe: &HashMap<String, Value>,
        probe_keys: &[String],
        matched: impl FnOnce(&[usize]) -> Result<bool, LiteError>,
    ) -> Result<bool, LiteError> {
        match self {
            Self::Empty => Ok(true),
            Self::RejectsAll => Ok(false),
            Self::Composite(index) => {
                Ok(!index.possibly_matches(&KeyTuple::of_row(probe, probe_keys)?))
            }
            Self::Single(buckets) => {
                let Some(key) = encoded_join_key(probe, probe_keys)? else {
                    return Ok(false);
                };
                match buckets.get(&key) {
                    Some(indices) => Ok(!matched(indices)?),
                    None => Ok(true),
                }
            }
        }
    }
}

/// Run a `NOT IN` hash join: emit each probe row `x NOT IN (build)` keeps,
/// through `stage`. A single-column match counts only when the join's
/// residual predicate accepts the merged row.
pub(super) fn hash_join_into(
    build: &[HashMap<String, Value>],
    probe: &[HashMap<String, Value>],
    build_keys: &[String],
    probe_keys: &[String],
    right_alias: Option<&str>,
    stage: &mut JoinEmission<'_, '_>,
    emit: &mut impl FnMut(HashMap<String, Value>) -> bool,
) -> Result<(), LiteError> {
    let decided = NotInBuild::new(build, build_keys)?;
    if matches!(decided, NotInBuild::RejectsAll) {
        return Ok(());
    }
    for left in probe {
        let keeps = decided.keeps(left, probe_keys, |indices| {
            if !stage.has_residual() {
                return Ok(!indices.is_empty());
            }
            for &index in indices {
                if stage
                    .accept(merge_rows(left, &build[index], right_alias))?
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
pub(super) fn not_in_rows(
    left: &[HashMap<String, Value>],
    right: &[HashMap<String, Value>],
    left_keys: &[String],
    right_keys: &[String],
    limit: usize,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let decided = NotInBuild::new(right, right_keys)?;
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
}
