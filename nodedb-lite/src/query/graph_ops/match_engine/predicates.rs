// SPDX-License-Identifier: Apache-2.0

//! WHERE-predicate evaluation for the MATCH executor:
//!
//! - node-id comparison, as text bytes;
//! - property comparison through `Value::sql_order`, over the CRDT document
//!   bound to the node (`WHERE a.field <op> 'literal'`);
//! - the `NOT EXISTS` sub-pattern.

use std::cmp::Ordering;

use nodedb_graph::CsrIndex;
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
/// The literal is typed as a WHERE literal is. The pair compares through
/// `Value::sql_order`: numbers of any kind by value, instants by time, two
/// strings as bytes. A NULL or an incomparable pair is unknown, so no
/// comparison holds, its negation included.
fn compare_value(val: &Value, op: &ComparisonOp, rhs: &str) -> bool {
    let expected = coerce_literal(rhs);
    val.sql_order(&expected)
        .is_some_and(|order| op_holds(op, order))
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

/// Compare a bound node-id string against a literal using a `ComparisonOp`.
///
/// A node id and the literal are both text, so they compare as bytes under
/// `Value::sql_order`. Neither side reads as a number.
fn compare_bound_string(bound: &str, op: &ComparisonOp, rhs: &str) -> bool {
    op_holds(op, bound.as_bytes().cmp(rhs.as_bytes()))
}

/// Whether `op` holds for two operands in `order`.
fn op_holds(op: &ComparisonOp, order: Ordering) -> bool {
    match op {
        ComparisonOp::Eq => order == Ordering::Equal,
        ComparisonOp::Neq => order != Ordering::Equal,
        ComparisonOp::Lt => order == Ordering::Less,
        ComparisonOp::Lte => order != Ordering::Greater,
        ComparisonOp::Gt => order == Ordering::Greater,
        ComparisonOp::Gte => order != Ordering::Less,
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

    const ALL_OPS: [ComparisonOp; 6] = [
        ComparisonOp::Eq,
        ComparisonOp::Neq,
        ComparisonOp::Lt,
        ComparisonOp::Lte,
        ComparisonOp::Gt,
        ComparisonOp::Gte,
    ];

    /// An incomparable pair is NULL under `Value::sql_order`, so it holds
    /// under no operator, its negation included. A bool is not a number,
    /// and text that does not read as a number does not compare to one.
    #[test]
    fn an_incomparable_property_holds_under_no_operator() {
        let cases = [
            (Value::String("abc".into()), "5"),
            (Value::Bool(true), "1"),
            (Value::Integer(1), "true"),
            (Value::Array(vec![Value::Integer(1)]), "1"),
        ];
        for (stored, literal) in cases {
            for op in ALL_OPS {
                assert!(
                    !compare_value(&stored, &op, literal),
                    "{stored:?} {op:?} {literal}"
                );
            }
        }
    }

    /// Text against a number reads as that number.
    #[test]
    fn numeric_text_property_compares_as_a_number() {
        let stored = Value::String("10".into());
        assert!(compare_value(&stored, &ComparisonOp::Eq, "10"));
        assert!(compare_value(&stored, &ComparisonOp::Gt, "9"));
        assert!(!compare_value(&stored, &ComparisonOp::Lt, "9"));
    }

    /// Two strings compare as bytes, and a bool property matches a bool
    /// literal.
    #[test]
    fn text_compares_as_bytes_and_bools_match_bools() {
        let stored = Value::String("apple".into());
        assert!(compare_value(&stored, &ComparisonOp::Lt, "banana"));
        assert!(compare_value(&Value::Bool(true), &ComparisonOp::Eq, "true"));
        assert!(compare_value(
            &Value::Bool(true),
            &ComparisonOp::Neq,
            "false"
        ));
    }

    /// Node ids are text, so they compare as bytes: `"10"` sorts before
    /// `"9"`.
    #[test]
    fn node_ids_compare_as_bytes() {
        assert!(compare_bound_string("10", &ComparisonOp::Lt, "9"));
        assert!(!compare_bound_string("1.0", &ComparisonOp::Eq, "1"));
        assert!(compare_bound_string("u1", &ComparisonOp::Eq, "u1"));
    }
}
