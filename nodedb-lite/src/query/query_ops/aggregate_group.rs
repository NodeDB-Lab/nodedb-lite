// SPDX-License-Identifier: Apache-2.0
//! The groups an Aggregate computes over.
//!
//! Each distinct group key holds the rows that share it. With no GROUP BY
//! key, every input row falls in one group. That group exists over no input
//! row too, so `SELECT count(*) WHERE false` answers one row with 0, as in
//! PostgreSQL.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_query::expr::GroupKeySpec;
use nodedb_types::value::Value;

use crate::error::LiteError;

/// Each group: its key values and its rows, by key discriminant.
pub(super) type GroupMap = HashMap<String, (Vec<Value>, Vec<HashMap<String, Value>>)>;

/// Group rows by the specified key columns.
///
/// `Value` does not implement `Hash`/`Eq`, so the string form of the key
/// is the `HashMap` discriminant, and the original `Vec<Value>` rides
/// beside it for output. An empty `group_by` gives one group, empty or not.
pub(super) fn group_rows(
    rows: &[HashMap<String, Value>],
    group_by: &[GroupKeySpec],
    crs: &CrsContext<'_>,
) -> Result<GroupMap, LiteError> {
    let mut groups: GroupMap = HashMap::new();
    if group_by.is_empty() {
        groups.insert(String::new(), (Vec::new(), rows.to_vec()));
        return Ok(groups);
    }
    for row in rows {
        let key: Vec<Value> = group_by
            .iter()
            .map(|spec| group_key_value(row, spec, crs))
            .collect::<Result<Vec<_>, LiteError>>()?;
        let key_str = value_key_str(&key);
        groups
            .entry(key_str)
            .or_insert_with(|| (key, Vec::new()))
            .1
            .push(row.clone());
    }
    Ok(groups)
}

/// The value `field` names in `row`. A qualified field `t.col` reads a
/// join's merged row under that key, and a single relation's row under the
/// bare column name. A missing field reads `Null`.
pub(super) fn read_field(row: &HashMap<String, Value>, field: &str) -> Value {
    row.get(field)
        .or_else(|| {
            field
                .rsplit_once('.')
                .and_then(|(_, column)| row.get(column))
        })
        .cloned()
        .unwrap_or(Value::Null)
}

/// Resolve one group key for a row.
///
/// A spec carrying an expression (e.g. `GROUP BY date_trunc('day', ts)`) is
/// evaluated against the row. Otherwise the named field is extracted directly.
/// A spec with neither groups everything under `Null`.
fn group_key_value(
    row: &HashMap<String, Value>,
    spec: &GroupKeySpec,
    crs: &CrsContext<'_>,
) -> Result<Value, LiteError> {
    match (&spec.expr, &spec.field) {
        (Some(expr), _) => Ok(expr.eval(&Value::Object(row.clone()), crs)?),
        (None, Some(field)) => Ok(read_field(row, field)),
        (None, None) => Ok(Value::Null),
    }
}

/// Stable string discriminant for a `Vec<Value>` group key.
fn value_key_str(key: &[Value]) -> String {
    key.iter()
        .map(value_discriminant)
        .collect::<Vec<_>>()
        .join("|")
}

fn value_discriminant(v: &Value) -> String {
    match v {
        Value::Null => "null".to_string(),
        Value::Bool(b) => format!("b:{b}"),
        Value::Integer(n) => format!("i:{n}"),
        Value::Float(f) => format!("f:{f}"),
        Value::String(s) => format!("s:{s}"),
        Value::Uuid(s) | Value::Ulid(s) | Value::Regex(s) => format!("str:{s}"),
        Value::Bytes(b) => format!("by:{}", b.len()),
        Value::Array(a) | Value::Set(a) => format!("a:{}", a.len()),
        Value::Object(m) => format!("o:{}", m.len()),
        _ => "other".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_key_makes_one_group_over_no_row() {
        let groups = group_rows(&[], &[], &CrsContext::builtin_only()).expect("group no row");
        assert_eq!(groups.len(), 1);
        assert!(
            groups
                .values()
                .all(|(key, rows)| key.is_empty() && rows.is_empty())
        );
    }

    #[test]
    fn a_key_makes_no_group_over_no_row() {
        let groups = group_rows(
            &[],
            &[GroupKeySpec::column("k")],
            &CrsContext::builtin_only(),
        )
        .expect("group no row");
        assert!(groups.is_empty());
    }
}
