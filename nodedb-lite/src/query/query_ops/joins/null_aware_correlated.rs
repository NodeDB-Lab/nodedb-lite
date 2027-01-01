// SPDX-License-Identifier: Apache-2.0
//! Correlated `NOT IN`: `x NOT IN (SELECT v ... WHERE inner = outer)`.
//!
//! The last join key is the value key. Every other key is a correlation
//! key. The build rows group by correlation identity. An outer row reads
//! every group whose correlation values match its own under the join match
//! rule: each pair orders `Equal` under `Value::sql_order`. The `NOT IN`
//! rules apply over the values those groups hold:
//! - A build row with a NULL correlation column belongs to no group.
//! - An outer row with a NULL correlation column reads no group, so it is
//!   kept.
//! - An outer row that reads no group is kept.
//! - Otherwise a NULL outer value, a NULL value in a group, the outer value
//!   found in a group, or a group value incomparable with the outer value
//!   drops the row. Any other row is kept.
//!
//! Groups never merge by bucket: `'5'` and `'5.0'` are two groups, and an
//! outer correlation value of 5 reads both.

use std::cell::RefCell;
use std::collections::HashMap;

use nodedb_query::join_match::{JoinBuckets, MatchScratch, NotInIndex};
use nodedb_query::msgpack_scan::join_values_identity;
use nodedb_types::value::Value;

use crate::error::LiteError;

use super::common::join_key;
use super::emission::JoinEmission;

/// Run a correlated `NOT IN` join: emit each probe row the `NOT IN` of the
/// groups it reads keeps, through `stage`. `build_keys` and `probe_keys`
/// pair up in order, value key last.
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

/// The `NOT IN` values of every group of a correlated build side. The hash
/// join and the LATERAL ON test share it.
#[derive(Debug)]
pub(crate) struct CorrelatedNotIn {
    /// Each group's correlation values, filed by bucket key.
    by_correlation: JoinBuckets,
    /// Each group's values, by group number.
    groups: Vec<NotInIndex>,
    /// Probe buffers, reused across probes.
    scratch: RefCell<MatchScratch>,
}

impl CorrelatedNotIn {
    /// The groups of `rows` by `build_keys`: correlation keys, value key
    /// last.
    pub(crate) fn build(
        rows: &[HashMap<String, Value>],
        build_keys: &[String],
    ) -> Result<Self, LiteError> {
        require_value_key(build_keys)?;
        let mut by_identity: HashMap<String, usize> = HashMap::new();
        let mut by_correlation = JoinBuckets::default();
        let mut groups: Vec<NotInIndex> = Vec::new();
        for (row_number, row) in rows.iter().enumerate() {
            let mut corr = join_key(row, build_keys);
            let Some(value) = corr.pop() else {
                continue;
            };
            if corr
                .iter()
                .any(|component| matches!(component, Value::Null))
            {
                continue;
            }
            let identity = join_values_identity(&corr)?;
            let group = match by_identity.get(&identity) {
                Some(&group) => group,
                None => {
                    let group = groups.len();
                    groups.push(NotInIndex::new(1)?);
                    by_correlation.insert(group, corr);
                    by_identity.insert(identity, group);
                    group
                }
            };
            if let Some(values) = groups.get_mut(group) {
                values.insert(row_number, vec![value]);
            }
        }
        Ok(Self {
            by_correlation,
            groups,
            scratch: RefCell::default(),
        })
    }

    /// Whether `NOT IN` holds for the outer row `row`. `probe_keys` are its
    /// correlation keys, value key last, in the order of the build keys.
    pub(crate) fn keeps(
        &self,
        row: &HashMap<String, Value>,
        probe_keys: &[String],
    ) -> Result<bool, LiteError> {
        require_value_key(probe_keys)?;
        let mut corr = join_key(row, probe_keys);
        let Some(value) = corr.pop() else {
            return Ok(true);
        };
        let mut scratch = self.scratch.borrow_mut();
        self.by_correlation.matches_into(&corr, &mut scratch);
        Ok(scratch
            .hits
            .iter()
            .filter_map(|&group| self.groups.get(group))
            .all(|values| !values.possibly_matches(std::slice::from_ref(&value))))
    }
}

/// Refuse `keys` when they hold no value key.
fn require_value_key(keys: &[String]) -> Result<(), LiteError> {
    if keys.is_empty() {
        return Err(nodedb_query::EvalError::ArgumentValue {
            function: "join",
            position: 1,
            reason: "a correlated NOT IN join carries no value key".into(),
        }
        .into());
    }
    Ok(())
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

    /// An outer correlation value reads every group whose correlation value
    /// `sql_order` reports equal. Numbers never match text strings.
    #[test]
    fn a_correlation_value_reads_every_equal_group() {
        let side = vec![
            row(&[("user_id", text("5")), ("tag", text("a"))]),
            row(&[("user_id", Value::Integer(5)), ("tag", text("b"))]),
            row(&[("user_id", text("5.0")), ("tag", text("c"))]),
            row(&[("user_id", text("abc")), ("tag", text("d"))]),
            row(&[("user_id", Value::Null), ("tag", text("e"))]),
        ];
        let user = |id: Value, name: &str| vec![row(&[("id", id), ("name", text(name))])];
        // 5 reads only group 5, never '5' or '5.0'.
        assert_eq!(kept(user(Value::Integer(5), "a"), &side), 1);
        assert_eq!(kept(user(Value::Integer(5), "b"), &side), 0);
        assert_eq!(kept(user(Value::Integer(5), "c"), &side), 1);
        assert_eq!(kept(user(Value::Integer(5), "d"), &side), 1);
        // '5' reads only group '5', never 5 or '5.0'.
        assert_eq!(kept(user(text("5"), "c"), &side), 1);
        assert_eq!(kept(user(text("5"), "b"), &side), 1);
        // '5.0' reads only group '5.0', never '5' or 5.
        assert_eq!(kept(user(text("5.0"), "a"), &side), 1);
        assert_eq!(kept(user(Value::Float(5.0), "a"), &side), 1);
        assert_eq!(kept(user(text("abc"), "d"), &side), 0);
        assert_eq!(kept(user(text("abc"), "e"), &side), 1);
    }

    /// A group value incomparable with the outer value drops the row.
    #[test]
    fn an_incomparable_group_value_drops_the_row() {
        let side = vec![row(&[("user_id", text("u1")), ("tag", Value::Bool(true))])];
        let user = |name: Value| vec![row(&[("id", text("u1")), ("name", name)])];
        assert_eq!(kept(user(Value::Integer(5)), &side), 0);
        assert_eq!(kept(user(Value::Bool(false)), &side), 1);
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
        assert!(matches!(result, Err(LiteError::DataException { .. })));
    }
}
