// SPDX-License-Identifier: Apache-2.0
//! SortMergeJoin: merge-join on sorted inputs.
//!
//! When `pre_sorted` is false, sorts both sides by the join key before merging.
//! When `pre_sorted` is true, streams both sides assuming they are already sorted.

use std::collections::HashMap;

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
use crate::query::query_ops::aggregate::value_cmp;

/// Inputs of a sort-merge join of two collections.
pub struct SortMergeSpec<'a> {
    pub left_collection: &'a str,
    pub right_collection: &'a str,
    pub on: &'a [(String, String)],
    pub join_type: &'a str,
    pub limit: usize,
    pub pre_sorted: bool,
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
        pre_sorted,
        scope,
    } = spec;
    let (mut columns, mut left_rows) =
        scan_collection_with_columns(engine, left_collection, scope).await?;
    let (right_columns, mut right_rows) =
        scan_collection_with_columns(engine, right_collection, scope).await?;

    let left_keys: Vec<String> = on.iter().map(|(l, _)| l.clone()).collect();
    let right_keys: Vec<String> = on.iter().map(|(_, r)| r.clone()).collect();

    if !pre_sorted {
        left_rows.sort_by(|a, b| compare_row_keys(a, b, &left_keys));
        right_rows.sort_by(|a, b| compare_row_keys(a, b, &right_keys));
    }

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

fn compare_row_keys(
    a: &HashMap<String, Value>,
    b: &HashMap<String, Value>,
    keys: &[String],
) -> std::cmp::Ordering {
    for k in keys {
        let av = a.get(k).unwrap_or(&Value::Null);
        let bv = b.get(k).unwrap_or(&Value::Null);
        let ord = value_cmp(av, bv);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

fn key_cmp(a: &[Value], b: &[Value]) -> std::cmp::Ordering {
    for (av, bv) in a.iter().zip(b.iter()) {
        let ord = value_cmp(av, bv);
        if ord != std::cmp::Ordering::Equal {
            return ord;
        }
    }
    std::cmp::Ordering::Equal
}

fn merge_sorted(
    left: Vec<HashMap<String, Value>>,
    right: Vec<HashMap<String, Value>>,
    left_keys: &[String],
    right_keys: &[String],
    join_type: &str,
    limit: usize,
) -> Vec<HashMap<String, Value>> {
    let mut output = Vec::new();
    let mut li = 0usize;
    let mut ri = 0usize;

    // Track which right indices were matched (for right/full outer).
    let mut right_matched = vec![false; right.len()];

    while li < left.len() && output.len() < limit {
        let lk = join_key(&left[li], left_keys);

        // Advance right past rows with smaller keys.
        while ri < right.len() {
            let rk = join_key(&right[ri], right_keys);
            if key_cmp(&rk, &lk) != std::cmp::Ordering::Less {
                break;
            }
            ri += 1;
        }

        // Collect all right rows matching the current left key.
        let mut match_ri = ri;
        let mut matched = false;
        while !lk.iter().any(|value| matches!(value, Value::Null)) && match_ri < right.len() {
            let rk = join_key(&right[match_ri], right_keys);
            if key_cmp(&rk, &lk) != std::cmp::Ordering::Equal {
                break;
            }
            matched = true;
            right_matched[match_ri] = true;

            match join_type {
                "semi" => {
                    output.push(left[li].clone());
                    break;
                }
                "anti" => break,
                _ => {
                    let merged = merge_rows(&left[li], &right[match_ri], None);
                    output.push(merged);
                    if output.len() >= limit {
                        return output;
                    }
                }
            }
            match_ri += 1;
        }

        if !matched {
            match join_type {
                "left" | "full" => {
                    output.push(left[li].clone());
                }
                "anti" => {
                    output.push(left[li].clone());
                }
                _ => {}
            }
        }

        li += 1;
    }

    // Unmatched right rows for right/full outer.
    if output.len() < limit && (join_type == "right" || join_type == "full") {
        for (idx, right_row) in right.iter().enumerate() {
            if !right_matched[idx] {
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
            let mut left = left;
            let mut right = right;
            let left_keys = ["l.key".into()];
            let right_keys = ["r.key".into()];
            left.sort_by(|a, b| compare_row_keys(a, b, &left_keys));
            right.sort_by(|a, b| compare_row_keys(a, b, &right_keys));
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
}
