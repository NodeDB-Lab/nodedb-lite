// SPDX-License-Identifier: Apache-2.0
//! Correlated `NOT IN`: `x NOT IN (SELECT v ... WHERE inner = outer)`.
//!
//! The last join key is the value key. Every other key is a correlation
//! key, and each correlation identity names one group of build rows. The
//! NULL rules of `NOT IN` apply within the group an outer row reads:
//! - A build row with a NULL correlation column belongs to no group.
//! - An outer row with a NULL correlation column reads an empty group, so
//!   it is kept.
//! - An outer row whose group is empty is kept.
//! - Otherwise a NULL outer value, a NULL value in the group, or the outer
//!   value found in the group drops the row. Any other row is kept.

use std::collections::{HashMap, HashSet};

use nodedb_types::value::Value;

use crate::error::LiteError;

use super::common::encoded_join_key;
use super::emission::JoinEmission;

/// What `NOT IN` reads of one group of build rows.
#[derive(Debug, Default)]
struct GroupFacts {
    /// Whether any row of the group has a NULL value.
    has_null: bool,
    /// The encoded identity of every non-NULL value in the group.
    values: HashSet<Vec<u8>>,
}

/// Run a correlated `NOT IN` join: emit each probe row the `NOT IN` of its
/// own group keeps, through `stage`. `build_keys` and `probe_keys` pair up
/// in order, value key last.
pub(super) fn hash_join_into(
    build: &[HashMap<String, Value>],
    probe: &[HashMap<String, Value>],
    build_keys: &[String],
    probe_keys: &[String],
    stage: &mut JoinEmission<'_, '_>,
    emit: &mut impl FnMut(HashMap<String, Value>) -> bool,
) -> Result<(), LiteError> {
    // The planner gives a correlated `NOT IN` no residual predicate. One
    // that carries it is refused, never answered without it.
    if stage.has_residual() {
        return Err(LiteError::Unsupported {
            detail: "a correlated NOT IN join with a residual ON predicate is not supported in \
                     Lite"
                .into(),
        });
    }
    let groups = CorrelatedNotIn::build(build, build_keys)?;
    for row in probe {
        if groups.keeps(row, probe_keys)? && stage.emit(row.clone(), emit)? {
            return Ok(());
        }
    }
    Ok(())
}

/// The `NOT IN` facts of every group of a correlated build side, keyed by
/// encoded correlation identity. The hash join and the LATERAL ON test
/// share it.
#[derive(Debug)]
pub(crate) struct CorrelatedNotIn {
    groups: HashMap<Vec<u8>, GroupFacts>,
}

impl CorrelatedNotIn {
    /// The groups of `rows` by `build_keys`: correlation keys, value key
    /// last.
    pub(crate) fn build(
        rows: &[HashMap<String, Value>],
        build_keys: &[String],
    ) -> Result<Self, LiteError> {
        let (value_key, corr_keys) = split_value_key(build_keys)?;
        let mut groups: HashMap<Vec<u8>, GroupFacts> = HashMap::new();
        for row in rows {
            let Some(corr) = encoded_join_key(row, corr_keys)? else {
                continue;
            };
            let facts = groups.entry(corr).or_default();
            match encoded_join_key(row, value_key)? {
                Some(value) => {
                    facts.values.insert(value);
                }
                None => facts.has_null = true,
            }
        }
        Ok(Self { groups })
    }

    /// Whether `NOT IN` holds for the outer row `row`. `probe_keys` are its
    /// correlation keys, value key last, in the order of the build keys.
    pub(crate) fn keeps(
        &self,
        row: &HashMap<String, Value>,
        probe_keys: &[String],
    ) -> Result<bool, LiteError> {
        let (value_key, corr_keys) = split_value_key(probe_keys)?;
        let Some(corr) = encoded_join_key(row, corr_keys)? else {
            return Ok(true);
        };
        let Some(group) = self.groups.get(&corr) else {
            return Ok(true);
        };
        let Some(value) = encoded_join_key(row, value_key)? else {
            return Ok(false);
        };
        Ok(!group.has_null && !group.values.contains(&value))
    }
}

/// The value key, last, as a one-key slice, and the correlation keys before
/// it.
fn split_value_key(keys: &[String]) -> Result<(&[String], &[String]), LiteError> {
    match keys.split_last() {
        Some((value, corr)) => Ok((std::slice::from_ref(value), corr)),
        None => Err(LiteError::BadRequest {
            detail: "a correlated NOT IN join carries no value key".into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::ANTI_NULL_AWARE_CORRELATED_JOIN;

    use super::super::common::hash_join;
    use super::*;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| ((*k).to_string(), v.clone()))
            .collect()
    }

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    /// The rows `NOT IN` keeps of each outer `(id, name)` against its group
    /// of `(user_id, tag)` rows.
    fn kept(outer: Vec<HashMap<String, Value>>, side: &[HashMap<String, Value>]) -> usize {
        hash_join(
            side.to_vec(),
            outer,
            &["user_id".into(), "tag".into()],
            &["id".into(), "name".into()],
            ANTI_NULL_AWARE_CORRELATED_JOIN,
            None,
            usize::MAX,
        )
        .expect("join")
        .len()
    }

    #[test]
    fn null_rules_apply_per_group() {
        let side = vec![
            row(&[("user_id", text("u1")), ("tag", text("gold"))]),
            row(&[("user_id", text("u2")), ("tag", text("silver"))]),
            // A NULL correlation column belongs to no group.
            row(&[("user_id", Value::Null), ("tag", text("ann"))]),
            row(&[("user_id", text("u2")), ("tag", Value::Null)]),
        ];
        let user = |id: Value, name: Value| vec![row(&[("id", id), ("name", name)])];
        // u1's group lacks "ann": kept.
        assert_eq!(kept(user(text("u1"), text("ann")), &side), 1);
        // u1's group holds "gold": dropped.
        assert_eq!(kept(user(text("u1"), text("gold")), &side), 0);
        // u2's group holds a NULL: dropped.
        assert_eq!(kept(user(text("u2"), text("bob")), &side), 0);
        // u3 has no group: kept, even with a NULL value.
        assert_eq!(kept(user(text("u3"), Value::Null), &side), 1);
        // A NULL correlation column reads an empty group: kept.
        assert_eq!(kept(user(Value::Null, text("ann")), &side), 1);
        // A NULL value against a non-empty group: dropped.
        assert_eq!(kept(user(text("u1"), Value::Null), &side), 0);
    }

    #[test]
    fn the_kept_row_holds_the_outer_side_only() {
        let side = vec![row(&[("user_id", text("u1")), ("tag", text("gold"))])];
        let outer = vec![row(&[("id", text("u1")), ("name", text("ann"))])];
        let rows = hash_join(
            side,
            outer.clone(),
            &["user_id".into(), "tag".into()],
            &["id".into(), "name".into()],
            ANTI_NULL_AWARE_CORRELATED_JOIN,
            None,
            usize::MAX,
        )
        .expect("join");
        assert_eq!(rows, outer);
    }

    #[test]
    fn a_join_with_no_key_is_refused() {
        let result = hash_join(
            Vec::new(),
            vec![row(&[("id", text("u1"))])],
            &[],
            &[],
            ANTI_NULL_AWARE_CORRELATED_JOIN,
            None,
            usize::MAX,
        );
        assert!(matches!(result, Err(LiteError::BadRequest { .. })));
    }
}
