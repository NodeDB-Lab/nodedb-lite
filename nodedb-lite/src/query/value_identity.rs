// SPDX-License-Identifier: Apache-2.0

//! Canonical value identity for grouping and row deduplication.
//!
//! GROUP BY, facets, DISTINCT, set operations and recursive CTEs decide
//! whether two values, or two rows, are one. The identity is the shared
//! canonical group identity
//! (`nodedb_query::msgpack_scan::group_key::encode_group_values`), the one
//! Origin groups and deduplicates by:
//! - `5`, `5.0` and a decimal `5.00` are one value of any numeric type.
//! - A decimal `1.5` and `1.50` are one value.
//! - A string stays a string, so `'5'` is not `5`.
//! - A nested object compares independent of its map order.

use std::collections::HashMap;

use nodedb_types::value::Value;

use crate::error::LiteError;

/// The marker that opens an object's ordered form, so an object never
/// matches an array that holds the same pairs.
const OBJECT_MARKER: &str = "\u{0}object";

/// `value` with every object rewritten as its key-ordered pairs, so its
/// identity does not depend on map order.
fn ordered(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let mut pairs: Vec<(String, Value)> = map.into_iter().collect();
            pairs.sort_by(|left, right| left.0.cmp(&right.0));
            let mut items = Vec::with_capacity(pairs.len() + 1);
            items.push(Value::String(OBJECT_MARKER.to_string()));
            for (key, value) in pairs {
                items.push(Value::Array(vec![Value::String(key), ordered(value)]));
            }
            Value::Array(items)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(ordered).collect()),
        Value::Set(items) => Value::Set(items.into_iter().map(ordered).collect()),
        other => other,
    }
}

/// The canonical identity text of `values`, in order.
pub(crate) fn values_identity(values: &[Value]) -> Result<String, LiteError> {
    encode(values.iter().cloned().map(ordered).collect())
}

/// The group identity of values already in ordered form.
fn encode(canonical: Vec<Value>) -> Result<String, LiteError> {
    Ok(nodedb_query::msgpack_scan::group_key::encode_group_values(
        &canonical,
    )?)
}

/// The identity of one row object, compared by column name: its name and
/// value pairs in name order. Column order does not change it.
pub(crate) fn named_row_identity(row: &HashMap<String, Value>) -> Result<String, LiteError> {
    let mut pairs: Vec<(&String, &Value)> = row.iter().collect();
    pairs.sort_by_key(|(name, _)| name.as_str());
    let mut values = Vec::with_capacity(pairs.len() * 2);
    for (name, value) in pairs {
        values.push(Value::String(name.clone()));
        values.push(ordered(value.clone()));
    }
    encode(values)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decimal(text: &str) -> Value {
        Value::Decimal(text.parse().expect("decimal"))
    }

    #[test]
    fn numbers_of_one_value_share_an_identity() {
        let five = values_identity(&[Value::Integer(5)]).expect("identity");
        assert_eq!(
            values_identity(&[Value::Float(5.0)]).expect("identity"),
            five
        );
        assert_eq!(values_identity(&[decimal("5.00")]).expect("identity"), five);
        assert_eq!(
            values_identity(&[decimal("1.5")]).expect("identity"),
            values_identity(&[decimal("1.50")]).expect("identity")
        );
        assert_ne!(
            values_identity(&[Value::String("5".into())]).expect("identity"),
            five
        );
    }

    #[test]
    fn an_object_identity_ignores_map_order() {
        let left = Value::Object(HashMap::from([
            ("a".to_string(), Value::Integer(1)),
            ("b".to_string(), decimal("2.0")),
        ]));
        let right = Value::Object(HashMap::from([
            ("b".to_string(), decimal("2")),
            ("a".to_string(), Value::Integer(1)),
        ]));
        assert_eq!(
            values_identity(&[left]).expect("identity"),
            values_identity(&[right]).expect("identity")
        );
    }

    #[test]
    fn a_row_identity_compares_by_column_name() {
        let row = HashMap::from([
            ("x".to_string(), decimal("1.5")),
            ("y".to_string(), Value::Integer(2)),
        ]);
        let twin = HashMap::from([
            ("y".to_string(), Value::Float(2.0)),
            ("x".to_string(), decimal("1.50")),
        ]);
        assert_eq!(
            named_row_identity(&row).expect("identity"),
            named_row_identity(&twin).expect("identity")
        );
    }
}
