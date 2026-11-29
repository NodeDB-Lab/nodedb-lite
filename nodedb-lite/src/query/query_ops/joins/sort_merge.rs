// SPDX-License-Identifier: Apache-2.0
//! SortMergeJoin: merge-join of two collections.
//!
//! Rows pair when every key column pair orders `Equal` under
//! `Value::sql_order`, the rule the hash join matches on. Both sides sort
//! by route key, so every pair that can match falls in one run of equal
//! route keys. Each pair in a run is confirmed under `sql_order`. A NULL
//! key matches nothing. Lite reads each side by a collection scan, so it
//! sorts both sides even when the plan reports them as sorted.

use std::cmp::Ordering;
use std::collections::HashMap;

use nodedb_query::join_match::{JoinKey, join_key_order, join_route_key, join_values_match};
use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::common::{
    columns_with_rows, join_key, maps_to_result_with_columns, merge_rows,
    scan_collection_with_columns,
};

/// Inputs of a sort-merge join of two collections.
pub struct SortMergeSpec<'a> {
    pub left_collection: &'a str,
    pub right_collection: &'a str,
    pub on: &'a [(String, String)],
    pub join_type: &'a str,
    pub limit: usize,
    /// The system-time scope both sides are read at.
    pub scope: SystemTimeScope,
}

pub async fn execute_sort_merge_join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    spec: SortMergeSpec<'_>,
) -> Result<QueryResult, LiteError> {
    let SortMergeSpec {
        left_collection,
        right_collection,
        on,
        join_type,
        limit,
        scope,
    } = spec;
    let (mut columns, left_rows) =
        scan_collection_with_columns(engine, left_collection, scope).await?;
    let (right_columns, right_rows) =
        scan_collection_with_columns(engine, right_collection, scope).await?;

    let left_keys: Vec<String> = on.iter().map(|(l, _)| l.clone()).collect();
    let right_keys: Vec<String> = on.iter().map(|(_, r)| r.clone()).collect();

    let effective_limit = if limit == 0 { usize::MAX } else { limit };
    columns = columns_with_rows(&columns, &left_rows);
    if !super::null_aware::emits_left_only(join_type) {
        columns.extend(right_columns);
        columns.extend(columns_with_rows(&[], &right_rows));
    }
    let output = if join_type == super::null_aware::NULL_AWARE_ANTI {
        super::null_aware::not_in_rows(
            &left_rows,
            &right_rows,
            &left_keys,
            &right_keys,
            effective_limit,
        )?
    } else if super::common::reads_key_groups(join_type) {
        // The hash probe counts each outer row's matches and reads each
        // group's NULL facts, so it decides these joins.
        super::common::hash_join(
            right_rows,
            left_rows,
            &right_keys,
            &left_keys,
            join_type,
            None,
            effective_limit,
        )?
    } else {
        merge_sorted(
            left_rows,
            right_rows,
            &left_keys,
            &right_keys,
            join_type,
            effective_limit,
        )
    };
    Ok(maps_to_result_with_columns(output, columns))
}

/// One row's route key and key values. `None` for a key with a NULL or
/// equal-nothing component: the row matches no row.
type MatchKey = Option<(JoinKey, Vec<Value>)>;

/// A row with its match key.
type KeyedRow = (MatchKey, HashMap<String, Value>);

/// `rows` with their match keys, sorted by route key. Rows without a key
/// sort first. The sort is stable, so rows of one route key keep their
/// input order.
fn sorted_by_route(rows: Vec<HashMap<String, Value>>, keys: &[String]) -> Vec<KeyedRow> {
    let mut keyed: Vec<KeyedRow> = rows
        .into_iter()
        .map(|row| {
            let values = join_key(&row, keys);
            let key = join_route_key(&values).map(|route| (route, values));
            (key, row)
        })
        .collect();
    keyed.sort_by(|(a, _), (b, _)| match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => Ordering::Less,
        (Some(_), None) => Ordering::Greater,
        (Some(a), Some(b)) => join_key_order(&a.0, &b.0),
    });
    keyed
}

/// Merge both sides by route key. Every pair that can match falls in one
/// run of equal route keys, and each pair in a run is confirmed under
/// `sql_order`: one route key holds `'5'` and `'5.0'`, which do not match.
fn merge_sorted(
    left: Vec<HashMap<String, Value>>,
    right: Vec<HashMap<String, Value>>,
    left_keys: &[String],
    right_keys: &[String],
    join_type: &str,
    limit: usize,
) -> Vec<HashMap<String, Value>> {
    let left = sorted_by_route(left, left_keys);
    let right = sorted_by_route(right, right_keys);
    let mut output = Vec::new();
    // The start of the right run of the current left route key.
    let mut ri = 0usize;

    // Which right rows some left row matched, for a right or full join.
    let mut right_matched = vec![false; right.len()];

    for (left_key, left_row) in &left {
        if output.len() >= limit {
            break;
        }
        let mut matched = false;
        if let Some(lk) = left_key {
            // Advance right past keyless rows and smaller route keys.
            while right.get(ri).is_some_and(|(rk, _)| {
                rk.as_ref()
                    .is_none_or(|rk| join_key_order(&rk.0, &lk.0).is_lt())
            }) {
                ri += 1;
            }
            // Confirm each right row of the run. The cursor stays at the run
            // start, so the next left row of this route key reads it again.
            let mut match_ri = ri;
            while let Some((Some(rk), right_row)) = right.get(match_ri)
                && join_key_order(&rk.0, &lk.0).is_eq()
            {
                if join_values_match(&lk.1, &rk.1) {
                    matched = true;
                    if let Some(flag) = right_matched.get_mut(match_ri) {
                        *flag = true;
                    }
                    match join_type {
                        "semi" => {
                            output.push(left_row.clone());
                            break;
                        }
                        "anti" => break,
                        _ => {
                            output.push(merge_rows(left_row, right_row, None));
                            if output.len() >= limit {
                                return output;
                            }
                        }
                    }
                }
                match_ri += 1;
            }
        }
        if !matched && matches!(join_type, "left" | "full" | "anti") {
            output.push(left_row.clone());
        }
    }

    // Unmatched right rows for right/full outer.
    if output.len() < limit && (join_type == "right" || join_type == "full") {
        for ((_, right_row), matched) in right.iter().zip(&right_matched) {
            if !matched {
                output.push(right_row.clone());
                if output.len() >= limit {
                    break;
                }
            }
        }
    }

    output
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::value::Value;
    use std::collections::HashMap;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    #[test]
    fn sort_merge_anti_discards_duplicate_matches_and_keeps_each_unmatched_row() {
        let mut left = vec![row(&[("l.key", Value::Integer(1))]); 1024];
        left.extend([
            row(&[("l.key", Value::Integer(2))]),
            row(&[("l.key", Value::Integer(2))]),
        ]);
        let right = vec![row(&[("r.key", Value::Integer(1))]); 1024];
        let result = merge_sorted(
            left,
            right,
            &["l.key".into()],
            &["r.key".into()],
            "anti",
            usize::MAX,
        );
        assert_eq!(
            result,
            [
                row(&[("l.key", Value::Integer(2))]),
                row(&[("l.key", Value::Integer(2))])
            ]
        );
    }

    #[test]
    fn sort_merge_null_keys_and_duplicate_semi_rows_match_hash_semantics() {
        for kind in ["inner", "left", "right", "full", "semi", "anti"] {
            let left = vec![
                row(&[("l.key", Value::Null)]),
                row(&[("l.key", Value::Integer(1))]),
                row(&[("l.key", Value::Integer(1))]),
            ];
            let right = vec![
                row(&[("r.key", Value::Null)]),
                row(&[("r.key", Value::Integer(1))]),
            ];
            let left_keys = ["l.key".into()];
            let right_keys = ["r.key".into()];
            let expected = super::super::common::hash_join(
                right.clone(),
                left.clone(),
                &right_keys,
                &left_keys,
                kind,
                None,
                usize::MAX,
            )
            .expect("hash join");
            let merged = merge_sorted(left, right, &left_keys, &right_keys, kind, usize::MAX);
            assert_eq!(merged, expected, "{kind}");
        }
    }

    #[test]
    fn sort_merge_pre_sorted_both_sides() {
        // Both sides are pre-sorted by "id".
        let left = vec![
            row(&[("id", Value::Integer(1)), ("lv", Value::Integer(10))]),
            row(&[("id", Value::Integer(2)), ("lv", Value::Integer(20))]),
            row(&[("id", Value::Integer(3)), ("lv", Value::Integer(30))]),
        ];
        let right = vec![
            row(&[("rid", Value::Integer(1)), ("rv", Value::Integer(100))]),
            row(&[("rid", Value::Integer(3)), ("rv", Value::Integer(300))]),
        ];
        let result = merge_sorted(
            left,
            right,
            &["id".into()],
            &["rid".into()],
            "inner",
            usize::MAX,
        );
        assert_eq!(result.len(), 2);
        let vals: Vec<i64> = result
            .iter()
            .map(|r| {
                if let Value::Integer(n) = r["rv"] {
                    n
                } else {
                    0
                }
            })
            .collect();
        assert!(vals.contains(&100));
        assert!(vals.contains(&300));
    }

    /// Join keys match by `Value::sql_order` equality: an integer joins the
    /// float of equal value. Text that reads as no number, and a bool, are
    /// incomparable with a number, so they join nothing.
    #[test]
    fn sort_merge_matches_numbers_by_value_and_never_mixed_kinds() {
        let left = vec![
            row(&[("l.key", Value::Integer(5))]),
            row(&[("l.key", Value::String("abc".into()))]),
            row(&[("l.key", Value::Float(2.0))]),
            row(&[("l.key", Value::Bool(true))]),
        ];
        let right = vec![
            row(&[("r.key", Value::Integer(1))]),
            row(&[("r.key", Value::Integer(2))]),
            row(&[("r.key", Value::Float(5.0))]),
        ];
        let merged = merge_sorted(
            left,
            right,
            &["l.key".into()],
            &["r.key".into()],
            "inner",
            usize::MAX,
        );
        let mut pairs: Vec<(Value, Value)> = merged
            .iter()
            .map(|r| (r["l.key"].clone(), r["r.key"].clone()))
            .collect();
        pairs.sort_by(|a, b| format!("{a:?}").cmp(&format!("{b:?}")));
        assert_eq!(
            pairs,
            [
                (Value::Float(2.0), Value::Integer(2)),
                (Value::Integer(5), Value::Float(5.0)),
            ]
        );
    }

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    /// The fixture of the join match rule: `'5'`, 5, 5.0, `'5.0'`, `'abc'`,
    /// NULL.
    fn fixture() -> Vec<Value> {
        vec![
            text("5"),
            Value::Integer(5),
            Value::Float(5.0),
            text("5.0"),
            text("abc"),
            Value::Null,
        ]
    }

    fn side(field: &str, values: Vec<Value>) -> Vec<HashMap<String, Value>> {
        values.into_iter().map(|v| row(&[(field, v)])).collect()
    }

    /// Each output row as its `(left key, right key)` pair, sorted.
    fn key_pairs(rows: &[HashMap<String, Value>]) -> Vec<String> {
        let mut pairs: Vec<String> = rows
            .iter()
            .map(|r| format!("{:?} {:?}", r.get("l.key"), r.get("r.key")))
            .collect();
        pairs.sort();
        pairs
    }

    fn merge(left: Vec<Value>, right: Vec<Value>, join_type: &str) -> Vec<HashMap<String, Value>> {
        merge_sorted(
            side("l.key", left),
            side("r.key", right),
            &["l.key".into()],
            &["r.key".into()],
            join_type,
            usize::MAX,
        )
    }

    /// The sort-merge join gives the rows the hash join gives, for every
    /// join type, over the fixture on both sides.
    #[test]
    fn sort_merge_pairs_the_fixture_as_the_hash_join_does() {
        for kind in ["inner", "left", "right", "full", "semi", "anti"] {
            let expected = super::super::common::hash_join(
                side("r.key", fixture()),
                side("l.key", fixture()),
                &["r.key".into()],
                &["l.key".into()],
                kind,
                None,
                usize::MAX,
            )
            .expect("hash join");
            let merged = merge(fixture(), fixture(), kind);
            assert_eq!(key_pairs(&merged), key_pairs(&expected), "{kind}");
        }
    }

    /// `'5'` and `'5.0'` share a route key and do not match. The right
    /// cursor stays at the run start, so a later left row of the run still
    /// reads every right row of it.
    #[test]
    fn sort_merge_confirms_each_pair_of_a_run() {
        let pairs = |rows: Vec<HashMap<String, Value>>| key_pairs(&rows);
        assert!(merge(vec![text("5")], vec![text("5.0")], "inner").is_empty());
        assert_eq!(
            pairs(merge(
                vec![text("5"), Value::Integer(5)],
                vec![text("5.0")],
                "inner"
            )),
            key_pairs(&[row(&[("l.key", Value::Integer(5)), ("r.key", text("5.0"))])])
        );
        assert_eq!(
            merge(
                vec![text("5"), text("5.0"), Value::Integer(5)],
                vec![text("5.0"), text("5")],
                "inner"
            )
            .len(),
            4,
            "'5' with '5', '5.0' with '5.0', 5 with both"
        );
        assert_eq!(
            merge(vec![text("5")], vec![text("5.0")], "semi"),
            Vec::<HashMap<String, Value>>::new()
        );
        assert_eq!(
            merge(vec![text("5")], vec![text("5.0")], "anti"),
            vec![row(&[("l.key", text("5"))])]
        );
    }

    /// An outer join null-extends exactly the rows no confirmed pair holds.
    #[test]
    fn sort_merge_outer_joins_flag_only_confirmed_pairs() {
        assert_eq!(
            key_pairs(&merge(vec![text("5")], vec![text("5.0")], "full")),
            key_pairs(&[row(&[("l.key", text("5"))]), row(&[("r.key", text("5.0"))])])
        );
        assert_eq!(
            key_pairs(&merge(
                vec![Value::Integer(5)],
                vec![text("5"), text("5.0"), text("abc")],
                "right"
            )),
            key_pairs(&[
                row(&[("l.key", Value::Integer(5)), ("r.key", text("5"))]),
                row(&[("l.key", Value::Integer(5)), ("r.key", text("5.0"))]),
                row(&[("r.key", text("abc"))]),
            ])
        );
        assert_eq!(
            key_pairs(&merge(
                vec![text("5.0"), text("abc")],
                vec![text("5")],
                "left"
            )),
            key_pairs(&[
                row(&[("l.key", text("5.0"))]),
                row(&[("l.key", text("abc"))])
            ])
        );
    }
}
