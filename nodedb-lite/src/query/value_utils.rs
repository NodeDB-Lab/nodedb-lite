// SPDX-License-Identifier: Apache-2.0
//! Shared scalar helpers for key components and key probes.

use nodedb_query::value_ops::coerced_eq;
use nodedb_types::value::Value;

/// Convert a scalar `Value` into the canonical string form used as a key
/// component. Non-scalar variants collapse to the empty string so they can
/// still produce a deterministic key segment.
pub fn value_to_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Integer(n) => n.to_string(),
        Value::Float(f) => f.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Uuid(s) => s.clone(),
        Value::Null => String::new(),
        _ => String::new(),
    }
}

/// Whether the stored key `stored` equals the probe `wanted` of a point
/// read, under `Value::sql_order`. SQL `=` with a NULL operand is unknown,
/// so a NULL on either side equals nothing. An incomparable pair is NULL
/// too, so a bool key never equals a number.
pub fn key_equals(stored: &Value, wanted: &Value) -> bool {
    coerced_eq(stored, wanted)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_null_key_equals_nothing() {
        assert!(!key_equals(&Value::Null, &Value::Null));
        assert!(!key_equals(&Value::Null, &Value::String(String::new())));
        assert!(!key_equals(&Value::String(String::new()), &Value::Null));
        assert!(key_equals(&Value::Integer(5), &Value::Float(5.0)));
        assert!(key_equals(
            &Value::String("u1".into()),
            &Value::String("u1".into())
        ));
    }

    #[test]
    fn an_incomparable_key_pair_equals_nothing() {
        assert!(!key_equals(&Value::Bool(true), &Value::Integer(1)));
        assert!(!key_equals(
            &Value::String("abc".into()),
            &Value::Integer(0)
        ));
        assert!(key_equals(&Value::String("7".into()), &Value::Integer(7)));
        assert!(!key_equals(
            &Value::String("1.0".into()),
            &Value::String("1".into())
        ));
    }
}
