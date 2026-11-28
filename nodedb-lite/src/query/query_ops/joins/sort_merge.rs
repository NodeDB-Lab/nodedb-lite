// SPDX-License-Identifier: Apache-2.0
//! SortMergeJoin: merge-join of two collections.
//!
//! Both sides sort by their join identity, the key a hash join matches on,
//! and the merge matches rows of equal identity. A NULL key matches nothing.
//! Lite reads each side by a collection scan, so it sorts both sides even
//! when the plan reports them as sorted.

use std::collections::HashMap;

use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::common::{
    columns_with_rows, encoded_join_key, maps_to_result_with_columns, merge_rows,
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
        )?
    };
    Ok(maps_to_result_with_columns(output, columns))
}

/// A row with its join identity. `None` when a key component is NULL.
type KeyedRow = (Option<Vec<u8>>, HashMap<String, Value>);

/// `rows` with their join identities, sorted by identity. NULL keys sort
/// first. The sort is stable, so equal keys keep their input order.
fn sorted_by_identity(
    rows: Vec<HashMap<String, Value>>,
    keys: &[String],
) -> Result<Vec<KeyedRow>, LiteError> {
    let mut keyed = rows
        .into_iter()
        .map(|row| Ok((encoded_join_key(&row, keys)?, row)))
        .collect::<Result<Vec<KeyedRow>, LiteError>>()?;
    keyed.sort_by(|(a, _), (b, _)| a.cmp(b));
    Ok(keyed)
}

fn merge_sorted(
    left: Vec<HashMap<String, Value>>,
    right: Vec<HashMap<String, Value>>,
    left_keys: &[String],
    right_keys: &[String],
    join_type: &str,
    limit: usize,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let left = sorted_by_identity(left, left_keys)?;
    let right = sorted_by_identity(right, right_keys)?;
    let mut output = Vec::new();
    let mut ri = 0usize;

    // Track which right indices were matched (for right/full outer).
    let mut right_matched = vec![false; right.len()];

    for (left_key, left_row) in &left {
        if output.len() >= limit {
            break;
        }
        let mut matched = false;
        if let Some(lk) = left_key {
            // Advance right past NULL keys and smaller keys.
            while ri < right.len() && right[ri].0.as_ref().is_none_or(|rk| rk < lk) {
                ri += 1;
            }
            // Collect all right rows matching the current left key.
            let mut match_ri = ri;
            while match_ri < right.len() && right[match_ri].0.as_ref() == Some(lk) {
                matched = true;
                right_matched[match_ri] = true;
                match join_type {
                    "semi" => {
                        output.push(left_row.clone());
                        break;
                    }
                    "anti" => break,
                    _ => {
                        output.push(merge_rows(left_row, &right[match_ri].1, None));
                        if output.len() >= limit {
                            return Ok(output);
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
        for (idx, (_, right_row)) in right.iter().enumerate() {
            if !right_matched[idx] {
                output.push(right_row.clone());
                if output.len() >= limit {
                    break;
                }
            }
        }
    }

    Ok(output)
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
        )
        .expect("merge");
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
            let merged = merge_sorted(left, right, &left_keys, &right_keys, kind, usize::MAX)
                .expect("merge");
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
        )
        .expect("merge");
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
        )
        .expect("merge");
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
}
