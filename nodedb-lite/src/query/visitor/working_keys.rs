// SPDX-License-Identifier: Apache-2.0

//! Working keys: row keys a plan adds to its rows for its own use.
//!
//! `DISTINCT ON` numbers each group's rows under a working key, and a later
//! tail keeps the rows numbered 1. Every tail keeps working keys on its
//! rows. The response boundary hides them, and row identity for DISTINCT
//! and set operations skips them.

use nodedb_query::working_field::{WORKING_FIELD_MARK, is_working_field};
use nodedb_types::result::QueryResult;

/// Whether the row key `column` is part of the row a client sees.
pub(crate) fn is_visible(column: &str) -> bool {
    !is_working_field(column)
}

/// Whether the row key `column` is `<qualifier>.<column>` under a working
/// qualifier, as a join keys the fields of a scalar subquery's side.
pub(crate) fn is_working_side_key(column: &str) -> bool {
    column
        .split_once('.')
        .is_some_and(|(qualifier, _)| qualifier.starts_with(WORKING_FIELD_MARK))
}

/// The positions of `columns` that count toward row identity.
pub(crate) fn identity_positions(columns: &[String]) -> Vec<usize> {
    columns
        .iter()
        .enumerate()
        .filter(|(_, column)| is_visible(column))
        .map(|(index, _)| index)
        .collect()
}

/// Remove every working column from `result`, with its row values.
pub(crate) fn hide_working_columns(result: &mut QueryResult) {
    if result.columns.iter().all(|column| is_visible(column)) {
        return;
    }
    let keep: Vec<bool> = result
        .columns
        .iter()
        .map(|column| is_visible(column))
        .collect();
    retain_positions(&mut result.columns, &keep);
    for row in &mut result.rows {
        retain_positions(row, &keep);
    }
}

/// Keep the items of `items` whose position `keep` marks. A position past
/// the end of `keep` stays.
fn retain_positions<T>(items: &mut Vec<T>, keep: &[bool]) {
    let mut position = 0;
    items.retain(|_| {
        let kept = keep.get(position).copied().unwrap_or(true);
        position += 1;
        kept
    });
}

#[cfg(test)]
mod tests {
    use nodedb_types::value::Value;

    use super::*;

    const RANK: &str = "\0\0distinct_on_row";

    #[test]
    fn hiding_removes_bare_and_qualified_working_columns() {
        let mut result = QueryResult {
            columns: vec!["a".into(), RANK.into(), "t.b".into(), format!("t.{RANK}")],
            rows: vec![vec![
                Value::Integer(1),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(1),
            ]],
            rows_affected: 0,
            command: None,
        };
        hide_working_columns(&mut result);
        assert_eq!(result.columns, ["a", "t.b"]);
        assert_eq!(result.rows, [vec![Value::Integer(1), Value::Integer(2)]]);
    }

    #[test]
    fn a_working_side_key_sits_under_a_working_qualifier() {
        assert!(is_working_side_key("\0\0scalar_0_00ff.\0\0scalar_value"));
        assert!(!is_working_side_key(&format!("t.{RANK}")));
        assert!(!is_working_side_key(RANK));
        assert!(!is_working_side_key("u.id"));
    }

    #[test]
    fn identity_skips_working_columns() {
        let columns = vec!["a".to_string(), RANK.to_string(), "b".to_string()];
        assert_eq!(identity_positions(&columns), [0, 2]);
    }
}
