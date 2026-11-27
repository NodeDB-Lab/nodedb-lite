// SPDX-License-Identifier: Apache-2.0

//! WHERE-predicate evaluation for MATCH executor: plain node equality, numeric
//! and lexicographic comparison, `NOT EXISTS` sub-pattern, plus CRDT
//! sub-field hydration (`WHERE a.field <op> 'literal'`).

use std::cmp::Ordering;

use nodedb_graph::CsrIndex;
use nodedb_query::value_ops::{coerced_eq, partial_compare_values};
use nodedb_types::SurrogateBitmap;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_value;

use super::ast::{ComparisonOp, WherePredicate};
use super::executor::{BindingRow, HydrationCtx, execute_clause};

/// Hydrate a single field from the CRDT document bound to `var_name` in `row`.
///
/// Returns `Ok(None)` when the document doesn't exist (row is excluded by the
/// caller), `Ok(Some(value))` on success, and `Err` on lock or missing
/// collection annotation.
fn hydrate_field(
    row: &BindingRow,
    var_name: &str,
    field: &str,
    hydration: Option<&HydrationCtx<'_>>,
) -> Result<Option<Value>, LiteError> {
    let ctx = hydration.ok_or_else(|| LiteError::Storage {
        detail: format!(
            "WHERE clause references node field '{var_name}.{field}' but binding has no \
             collection annotation; declare MATCH (a:Label) where Label is a registered \
             document collection"
        ),
    })?;

    let node_id = match row.get(var_name) {
        Some(id) => id,
        None => return Ok(None),
    };

    let crdt = ctx.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    let loro_val = match crdt.read(ctx.collection, node_id) {
        Some(v) => v,
        None => return Ok(None),
    };
    drop(crdt);

    let ndb_val = loro_value_to_value(&loro_val)?;
    match ndb_val {
        Value::Object(mut map) => Ok(map.remove(field)),
        _ => Ok(None),
    }
}

/// Compare a hydrated `Value` against a WHERE literal using a `ComparisonOp`.
///
/// The literal is typed as a WHERE literal is, and the pair compares
/// through the shared typed comparison (`value_ops`): numbers of any kind
/// compare by value, instants by time. A NULL stored value is unknown, so
/// no comparison holds.
fn compare_value(val: &Value, op: &ComparisonOp, rhs: &str) -> bool {
    let expected = coerce_literal(rhs);
    if val.is_null() || expected.is_null() {
        return false;
    }
    let order = || partial_compare_values(val, &expected);
    match op {
        ComparisonOp::Eq => coerced_eq(val, &expected),
        ComparisonOp::Neq => !coerced_eq(val, &expected),
        ComparisonOp::Lt => order() == Some(Ordering::Less),
        ComparisonOp::Lte => matches!(order(), Some(Ordering::Less | Ordering::Equal)),
        ComparisonOp::Gt => order() == Some(Ordering::Greater),
        ComparisonOp::Gte => matches!(order(), Some(Ordering::Greater | Ordering::Equal)),
    }
}

/// The typed value of a raw WHERE literal. The parser stores the literal
/// as a bare string, so `"25"` compares as the integer `25` against an
/// integer field. The ladder is integer, float, bool, else text.
fn coerce_literal(rhs: &str) -> Value {
    if let Ok(i) = rhs.parse::<i64>() {
        Value::Integer(i)
    } else if let Ok(f) = rhs.parse::<f64>() {
        Value::Float(f)
    } else if let Ok(b) = rhs.parse::<bool>() {
        Value::Bool(b)
    } else {
        Value::String(rhs.to_string())
    }
}

/// Compare a bound node-id string against a literal using a `ComparisonOp`,
/// preferring numeric comparison when both sides parse as `f64`.
fn compare_bound_string(bound: &str, op: &ComparisonOp, rhs: &str) -> bool {
    if let (Ok(a), Ok(b)) = (bound.parse::<f64>(), rhs.parse::<f64>()) {
        return match op {
            ComparisonOp::Eq => (a - b).abs() < f64::EPSILON,
            ComparisonOp::Neq => (a - b).abs() >= f64::EPSILON,
            ComparisonOp::Lt => a < b,
            ComparisonOp::Lte => a <= b,
            ComparisonOp::Gt => a > b,
            ComparisonOp::Gte => a >= b,
        };
    }
    match op {
        ComparisonOp::Eq => bound == rhs,
        ComparisonOp::Neq => bound != rhs,
        ComparisonOp::Lt => bound < rhs,
        ComparisonOp::Lte => bound <= rhs,
        ComparisonOp::Gt => bound > rhs,
        ComparisonOp::Gte => bound >= rhs,
    }
}

pub(super) fn apply_predicate(
    rows: Vec<BindingRow>,
    predicate: &WherePredicate,
    csr: &CsrIndex,
    frontier_bitmap: Option<&SurrogateBitmap>,
    hydration: Option<&HydrationCtx<'_>>,
) -> Result<Vec<BindingRow>, LiteError> {
    match predicate {
        WherePredicate::Equals {
            binding,
            field,
            value,
        } => {
            if field.is_empty() || field == binding {
                Ok(rows
                    .into_iter()
                    .filter(|row| row.get(binding).is_some_and(|v| v == value))
                    .collect())
            } else {
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    if let Some(val) = hydrate_field(&row, binding, field, hydration)?
                        && compare_value(&val, &ComparisonOp::Eq, value)
                    {
                        out.push(row);
                    }
                }
                Ok(out)
            }
        }
        WherePredicate::Comparison {
            binding,
            field,
            op,
            value,
        } => {
            if field.is_empty() || field == binding {
                Ok(rows
                    .into_iter()
                    .filter(|row| {
                        row.get(binding)
                            .is_some_and(|bound| compare_bound_string(bound, op, value))
                    })
                    .collect())
            } else {
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    if let Some(val) = hydrate_field(&row, binding, field, hydration)?
                        && compare_value(&val, op, value)
                    {
                        out.push(row);
                    }
                }
                Ok(out)
            }
        }
        WherePredicate::NotExists { sub_pattern } => Ok(rows
            .into_iter()
            .filter(|row| {
                execute_clause(sub_pattern, csr, std::slice::from_ref(row), frontier_bitmap)
                    .is_empty()
            })
            .collect()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_null_property_fails_every_comparison() {
        for op in [
            ComparisonOp::Eq,
            ComparisonOp::Neq,
            ComparisonOp::Lt,
            ComparisonOp::Lte,
            ComparisonOp::Gt,
            ComparisonOp::Gte,
        ] {
            assert!(!compare_value(&Value::Null, &op, "5"), "{op:?}");
        }
        assert!(compare_value(&Value::Integer(12), &ComparisonOp::Gt, "5"));
        assert!(compare_value(
            &Value::Float(12.5),
            &ComparisonOp::Eq,
            "12.5"
        ));
        assert!(compare_value(&Value::Integer(5), &ComparisonOp::Neq, "4"));
        assert!(compare_value(
            &Value::String("bob".into()),
            &ComparisonOp::Eq,
            "bob"
        ));
    }
}
