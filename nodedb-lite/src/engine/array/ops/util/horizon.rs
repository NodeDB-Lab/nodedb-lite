// SPDX-License-Identifier: Apache-2.0

//! The horizon summary row of a temporal array read.
//!
//! Origin ends a temporal aggregate or elementwise read with one
//! `{"truncated_before_horizon": bool}` row. A live read carries no such row.
//! Lite's rows are positional, so the flag takes its own last column. The
//! summary row is NULL in every other column, and every other row is NULL
//! in the flag column.

use nodedb_types::value::Value;

/// The column the horizon flag is reported under.
pub const HORIZON_COLUMN: &str = "truncated_before_horizon";

/// Append the horizon column and the summary row holding `truncated`.
pub fn push_horizon_summary(
    columns: &mut Vec<String>,
    rows: &mut Vec<Vec<Value>>,
    truncated: bool,
) {
    let width = columns.len();
    for row in rows.iter_mut() {
        row.push(Value::Null);
    }
    let mut summary = vec![Value::Null; width];
    summary.push(Value::Bool(truncated));
    rows.push(summary);
    columns.push(HORIZON_COLUMN.to_string());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_summary_row_holds_only_the_flag() {
        let mut columns = vec!["result".to_string()];
        let mut rows = vec![vec![Value::Integer(3)]];
        push_horizon_summary(&mut columns, &mut rows, true);
        assert_eq!(columns, vec!["result", HORIZON_COLUMN]);
        assert_eq!(
            rows,
            vec![
                vec![Value::Integer(3), Value::Null],
                vec![Value::Null, Value::Bool(true)],
            ]
        );
    }
}
