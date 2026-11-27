// SPDX-License-Identifier: Apache-2.0
//! Shared scalar helpers for key components and key probes.

use std::cmp::Ordering;

use nodedb_query::value_ops::compare_values;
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
/// read. SQL `=` with a NULL operand is unknown, so a NULL on either side
/// equals nothing.
pub fn key_equals(stored: &Value, wanted: &Value) -> bool {
    !stored.is_null() && !wanted.is_null() && compare_values(stored, wanted) == Ordering::Equal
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
}
