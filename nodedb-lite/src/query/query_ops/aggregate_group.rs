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

/// Each group: its key values and borrowed row references, by key discriminant.
pub(super) type GroupMap<'a> = HashMap<String, (Vec<Value>, Vec<&'a HashMap<String, Value>>)>;

/// Group rows by the specified key columns.
///
/// `Value` does not implement `Hash`/`Eq`, so the canonical identity text
/// of the key is the `HashMap` discriminant, and the first row's
/// `Vec<Value>` rides beside it for output. An empty `group_by` gives one
/// group, empty or not.
pub(super) fn group_rows<'a>(
    rows: &'a [HashMap<String, Value>],
    group_by: &[GroupKeySpec],
    crs: &CrsContext<'_>,
) -> Result<GroupMap<'a>, LiteError> {
    let mut groups: GroupMap<'a> = HashMap::new();
    if group_by.is_empty() {
        groups.insert(String::new(), (Vec::new(), rows.iter().collect()));
        return Ok(groups);
    }
    for row in rows {
        let key: Vec<Value> = group_by
            .iter()
            .map(|spec| group_key_value(row, spec, crs))
            .collect::<Result<Vec<_>, LiteError>>()?;
        let key_str = value_key_str(&key)?;
        groups
            .entry(key_str)
            .or_insert_with(|| (key, Vec::new()))
            .1
            .push(row);
    }
    Ok(groups)
}

const NULL_VALUE: Value = Value::Null;

/// The value `field` names in `row`. A qualified field `t.col` reads a
/// join's merged row under that key, and a single relation's row under the
/// bare column name. A missing field reads `Null`.
pub(super) fn read_field_ref<'a>(row: &'a HashMap<String, Value>, field: &str) -> &'a Value {
    row.get(field)
        .or_else(|| {
            field
                .rsplit_once('.')
                .and_then(|(_, column)| row.get(column))
        })
        .unwrap_or(&NULL_VALUE)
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
        (Some(expr), _) => Ok(expr.eval_borrowed(row, crs)?),
        (None, Some(field)) => Ok(read_field_ref(row, field).clone()),
        (None, None) => Ok(Value::Null),
    }
}

/// The canonical identity of a `Vec<Value>` group key, the identity
/// Origin groups by. Values of one exact value share it whatever their
/// numeric type or scale: `5`, `5.0` and a decimal `5.00` are one group,
/// and `1.5` and `1.50` are one group. A string stays apart from a number.
fn value_key_str(key: &[Value]) -> Result<String, LiteError> {
    crate::query::value_identity::values_identity(key)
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

    /// Decimals of one value at different scales are one group. A string
    /// of the same text and two distinct instants each stay apart.
    #[test]
    fn a_key_groups_by_value_identity() {
        let decimal = |text: &str| Value::Decimal(text.parse().expect("decimal"));
        let row = |value: Value| HashMap::from([("k".to_string(), value)]);
        let rows = [
            row(decimal("1.5")),
            row(decimal("1.50")),
            row(Value::Float(1.5)),
            row(Value::String("1.5".into())),
            row(Value::DateTime(nodedb_types::NdbDateTime::from_micros(1))),
            row(Value::DateTime(nodedb_types::NdbDateTime::from_micros(2))),
        ];
        let groups = group_rows(
            &rows,
            &[GroupKeySpec::column("k")],
            &CrsContext::builtin_only(),
        )
        .expect("group rows");
        let mut sizes: Vec<usize> = groups.values().map(|(_, rows)| rows.len()).collect();
        sizes.sort_unstable();
        assert_eq!(sizes, vec![1, 1, 1, 3]);
    }
}
