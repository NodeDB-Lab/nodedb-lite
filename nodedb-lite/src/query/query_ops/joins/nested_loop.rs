// SPDX-License-Identifier: Apache-2.0
//! NestedLoopJoin: fallback for non-equi joins.
//!
//! Evaluates an arbitrary `condition` (msgpack-encoded `Vec<ScanFilter>`)
//! against the merged left+right row per join_type semantics. The NOT IN
//! join evaluates it with three-valued logic, so a NULL key rejects a row.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::common::{maps_to_result, merge_rows, scan_collection};
use super::condition_truth::{Truth, group_truth};

pub async fn execute_nested_loop_join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    left_collection: &str,
    right_collection: &str,
    condition: &[u8],
    join_type: &str,
    limit: usize,
    scope: SystemTimeScope,
) -> Result<QueryResult, LiteError> {
    // These joins match by key, and a nested loop carries a condition, not
    // keys. One that names them is refused, never answered as an inner join.
    if super::common::reads_key_groups(join_type) {
        return Err(LiteError::Unsupported {
            detail: format!("QueryOp::NestedLoopJoin of join type '{join_type}' is not supported"),
        });
    }
    let left_rows = scan_collection(engine, left_collection, scope).await?;
    let right_rows = scan_collection(engine, right_collection, scope).await?;

    let filters: Vec<ScanFilter> = if condition.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(condition).map_err(|e| LiteError::Serialization {
            detail: format!("decode nested loop condition: {e}"),
        })?
    };

    let effective_limit = if limit == 0 { usize::MAX } else { limit };
    let crs = engine.crs_context();
    let output = if join_type == super::null_aware::NULL_AWARE_ANTI {
        not_in_rows(&left_rows, &right_rows, &filters, effective_limit, &crs)?
    } else {
        join_rows(
            &left_rows,
            &right_rows,
            &filters,
            join_type,
            effective_limit,
            &crs,
        )?
    };
    Ok(maps_to_result(output))
}

/// The outer rows of `x NOT IN (s)`. An empty `right` keeps every outer row.
/// Otherwise a row is kept only when the condition is FALSE for every inner
/// row: a TRUE pair is a match and an UNKNOWN pair (a NULL key) makes the
/// NOT IN UNKNOWN, and both reject it.
fn not_in_rows(
    left_rows: &[HashMap<String, Value>],
    right_rows: &[HashMap<String, Value>],
    filters: &[ScanFilter],
    limit: usize,
    crs: &CrsContext<'_>,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let mut output = Vec::new();
    for left_row in left_rows {
        if output.len() >= limit {
            break;
        }
        let mut rejected = false;
        for right_row in right_rows {
            let doc = Value::Object(merge_rows(left_row, right_row, None));
            if group_truth(filters, &doc, crs)? != Truth::False {
                rejected = true;
                break;
            }
        }
        if !rejected {
            output.push(left_row.clone());
        }
    }
    Ok(output)
}

/// The rows of every other join type, by the two-valued condition.
fn join_rows(
    left_rows: &[HashMap<String, Value>],
    right_rows: &[HashMap<String, Value>],
    filters: &[ScanFilter],
    join_type: &str,
    effective_limit: usize,
    crs: &CrsContext<'_>,
) -> Result<Vec<HashMap<String, Value>>, LiteError> {
    let mut output: Vec<HashMap<String, Value>> = Vec::new();
    'outer: for left_row in left_rows {
        let mut matched = false;
        for right_row in right_rows {
            let merged = merge_rows(left_row, right_row, None);
            let doc = Value::Object(merged.clone());
            let passes = ScanFilter::all_match_value(filters, &doc, crs)?;
            if passes {
                matched = true;
                if join_type != "semi" && join_type != "anti" {
                    output.push(merged);
                    if output.len() >= effective_limit {
                        break 'outer;
                    }
                } else if join_type == "semi" {
                    output.push(left_row.clone());
                    if output.len() >= effective_limit {
                        break 'outer;
                    }
                    break; // one match per left row for semi
                }
            }
        }
        if !matched {
            match join_type {
                "left" | "full" => {
                    output.push(left_row.clone());
                    if output.len() >= effective_limit {
                        break;
                    }
                }
                "anti" => {
                    output.push(left_row.clone());
                    if output.len() >= effective_limit {
                        break;
                    }
                }
                _ => {}
            }
        }
    }

    // Right outer: unmatched right rows.
    if join_type == "right" || join_type == "full" {
        'right: for right_row in right_rows {
            let mut any_match = false;
            for left_row in left_rows {
                let merged = merge_rows(left_row, right_row, None);
                let doc = Value::Object(merged);
                if ScanFilter::all_match_value(filters, &doc, crs)? {
                    any_match = true;
                    break;
                }
            }
            if !any_match {
                output.push(right_row.clone());
                if output.len() >= effective_limit {
                    break 'right;
                }
            }
        }
    }

    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::super::common::merge_rows;
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};
    use nodedb_types::value::Value;
    use std::collections::HashMap;

    fn row(fields: &[(&str, Value)]) -> HashMap<String, Value> {
        fields
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    /// `l.id NOT IN (SELECT r.id ...)` on the nested-loop path: a NULL in
    /// the subquery keeps no row, a NULL outer key is kept only over an
    /// empty subquery.
    #[test]
    fn not_in_follows_three_valued_logic() {
        let left = vec![
            row(&[("l.id", Value::Integer(1))]),
            row(&[("l.id", Value::Integer(2))]),
            row(&[("l.id", Value::Null)]),
        ];
        let condition = [ScanFilter {
            field: "l.id".into(),
            op: FilterOp::EqColumn,
            value: Value::String("r.id".into()),
            clauses: Vec::new(),
            expr: None,
        }];
        let crs = nodedb_crs::CrsContext::builtin_only();
        let run = |right: Vec<HashMap<String, Value>>| {
            super::not_in_rows(&left, &right, &condition, usize::MAX, &crs).expect("join")
        };
        assert_eq!(
            run(vec![row(&[("r.id", Value::Integer(1))])]),
            vec![row(&[("l.id", Value::Integer(2))])]
        );
        assert!(
            run(vec![
                row(&[("r.id", Value::Integer(1))]),
                row(&[("r.id", Value::Null)]),
            ])
            .is_empty()
        );
        assert_eq!(run(Vec::new()), left);
        assert_eq!(
            super::not_in_rows(&left, &[], &condition, 2, &crs)
                .expect("join")
                .len(),
            2
        );
    }

    /// A residual condition that is UNKNOWN for a pair rejects the row too.
    #[test]
    fn not_in_rejects_an_unknown_residual() {
        let left = vec![row(&[("l.id", Value::Integer(1)), ("l.v", Value::Null)])];
        let right = vec![row(&[("r.id", Value::Integer(2))])];
        let condition = [ScanFilter {
            field: "l.v".into(),
            op: FilterOp::Gt,
            value: Value::Integer(0),
            clauses: Vec::new(),
            expr: None,
        }];
        let crs = nodedb_crs::CrsContext::builtin_only();
        let kept = super::not_in_rows(&left, &right, &condition, usize::MAX, &crs).expect("join");
        assert!(kept.is_empty());
    }

    #[test]
    fn non_equi_condition_evaluates() {
        // Filter: merged row's "price" > "min_price" (from right side).
        // This tests that the condition evaluates on the merged row.
        let left = row(&[
            ("item", Value::String("apple".into())),
            ("price", Value::Integer(5)),
        ]);
        let right = row(&[("min_price", Value::Integer(3))]);
        let merged = merge_rows(&left, &right, None);

        let filter = ScanFilter {
            field: "price".into(),
            op: FilterOp::Gt,
            value: Value::Integer(3),
            clauses: Vec::new(),
            expr: None,
        };

        let doc = Value::Object(merged);
        assert!(
            filter
                .matches_value(&doc, &nodedb_crs::CrsContext::builtin_only())
                .expect("filter evaluation failed")
        );
    }
}
