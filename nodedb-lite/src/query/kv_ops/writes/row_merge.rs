// SPDX-License-Identifier: Apache-2.0
//! Pure row computations for KV field set and transfer.
//!
//! Both follow Origin's KV handlers rule for rule, so Lite and Origin store
//! the same bytes and refuse the same writes:
//! - A raw body (the single-`value` form) is not a set of typed columns. A
//!   field set or transfer against it is a `TypeMismatch`, as Redis refuses
//!   `HSET` on a string key. It is never replaced by a map.
//! - Field values arrive as standard MessagePack. Empty bytes set `NULL`.
//! - The result re-encodes in the shape the row was read in, so a native
//!   row keeps its typed columns. A fresh row is a map body.

use std::collections::HashMap;
use std::fmt::Display;

use nodedb_crs::CrsContext;
use nodedb_physical::physical_plan::{TransferAmount, UpdateValue};
use nodedb_query::msgpack_scan::KvBodyShape;
use nodedb_types::value::Value;
use rust_decimal::Decimal;

use crate::error::LiteError;
use crate::query::kv_ops::body::{encode_kv_body, kv_body_columns};

/// The typed columns of `body` and its shape, refusing a raw body with
/// `TypeMismatch`.
fn typed_columns(
    collection: &str,
    body: &[u8],
    what: &str,
) -> Result<(HashMap<String, Value>, KvBodyShape), LiteError> {
    let (columns, shape) = kv_body_columns(body)?;
    if shape == KvBodyShape::Raw {
        return Err(LiteError::TypeMismatch {
            collection: collection.to_owned(),
            detail: format!("{what} holds a bare value, not a hash; it requires typed columns"),
        });
    }
    Ok((columns, shape))
}

/// Merge `updates` into `current` (an absent key starts from no columns)
/// and encode the merged row.
///
/// Each update is either a `Literal` MessagePack payload (empty sets `NULL`)
/// or an `Expr` evaluated against the pre-update row snapshot (including
/// `key` when absent).
pub(crate) fn merge_field_updates(
    collection: &str,
    key: &[u8],
    current: Option<&[u8]>,
    updates: &[(String, UpdateValue)],
    crs: &CrsContext<'_>,
) -> Result<Vec<u8>, LiteError> {
    let (mut row, shape) = match current {
        None => (HashMap::new(), KvBodyShape::Map),
        Some(body) => typed_columns(collection, body, "key")?,
    };
    let snapshot = updates
        .iter()
        .any(|(_, v)| matches!(v, UpdateValue::Expr(_)))
        .then(|| {
            let mut snap = row.clone();
            snap.entry("key".to_string())
                .or_insert_with(|| Value::String(String::from_utf8_lossy(key).into_owned()));
            Value::Object(snap)
        });
    for (field, update_val) in updates {
        let value = match update_val {
            UpdateValue::Literal(bytes) => {
                if bytes.is_empty() {
                    Value::Null
                } else {
                    nodedb_types::value_from_msgpack(bytes).map_err(|e| {
                        LiteError::Serialization {
                            detail: format!("field set '{field}': msgpack decode: {e}"),
                        }
                    })?
                }
            }
            UpdateValue::Expr(expr) => {
                let Some(snap) = snapshot.as_ref() else {
                    return Err(LiteError::Internal {
                        detail: format!("field set '{field}': missing expression snapshot"),
                    });
                };
                expr.eval(snap, crs)?
            }
        };
        row.insert(field.clone(), value);
    }
    encode_kv_body(row, shape)
}

/// The two rows a fungible transfer writes.
#[derive(Debug)]
pub(crate) struct TransferRows {
    pub source: Vec<u8>,
    pub dest: Vec<u8>,
}

/// Move `amount` of the numeric `field` from `source` to `dest`.
///
/// An absent `dest` becomes a row holding only `field`. A `dest` without
/// `field` starts at 0. A source without a numeric `field`, a non-numeric
/// `field` on either side, or a raw body on either side is a
/// `TypeMismatch`. A source balance below `amount` is refused.
///
/// A decimal amount, or a decimal balance on either side, moves by exact
/// decimal arithmetic, and both balances are stored as typed decimals.
/// Every other transfer moves by float arithmetic.
pub(crate) fn compute_transfer(
    collection: &str,
    source: &[u8],
    dest: Option<&[u8]>,
    field: &str,
    amount: TransferAmount,
) -> Result<TransferRows, LiteError> {
    let (mut source_row, source_shape) = typed_columns(collection, source, "source")?;
    let (mut dest_row, dest_shape) = match dest.filter(|b| !b.is_empty()) {
        None => (HashMap::with_capacity(1), KvBodyShape::Map),
        Some(body) => typed_columns(collection, body, "destination")?,
    };
    let holds_decimal =
        |row: &HashMap<String, Value>| matches!(row.get(field), Some(Value::Decimal(_)));
    let (source_after, dest_after) = if matches!(amount, TransferAmount::Decimal(_))
        || holds_decimal(&source_row)
        || holds_decimal(&dest_row)
    {
        move_decimal(collection, &source_row, &dest_row, field, amount)?
    } else {
        move_float(collection, &source_row, &dest_row, field, amount.to_f64())?
    };
    source_row.insert(field.to_owned(), source_after);
    dest_row.insert(field.to_owned(), dest_after);
    Ok(TransferRows {
        source: encode_kv_body(source_row, source_shape)?,
        dest: encode_kv_body(dest_row, dest_shape)?,
    })
}

/// The source and destination balances a float transfer stores.
fn move_float(
    collection: &str,
    source: &HashMap<String, Value>,
    dest: &HashMap<String, Value>,
    field: &str,
    amount: f64,
) -> Result<(Value, Value), LiteError> {
    let have =
        numeric_field(collection, source, field)?.ok_or_else(|| missing(collection, field))?;
    if have < amount {
        return Err(insufficient(collection, have, amount));
    }
    let dest_balance = numeric_field(collection, dest, field)?.unwrap_or(0.0);
    Ok((
        numeric_value(have - amount),
        numeric_value(dest_balance + amount),
    ))
}

/// The source and destination balances an exact decimal transfer stores.
/// A sum past the `Decimal` range is `NumericValueOutOfRange`.
fn move_decimal(
    collection: &str,
    source: &HashMap<String, Value>,
    dest: &HashMap<String, Value>,
    field: &str,
    amount: TransferAmount,
) -> Result<(Value, Value), LiteError> {
    let amount = amount
        .to_decimal()
        .ok_or_else(|| LiteError::NumericValueOutOfRange {
            detail: format!("TRANSFER amount {amount} is out of range for DECIMAL field '{field}'"),
        })?;
    let have =
        decimal_field(collection, source, field)?.ok_or_else(|| missing(collection, field))?;
    if have < amount {
        return Err(insufficient(collection, have, amount));
    }
    let dest_balance = decimal_field(collection, dest, field)?.unwrap_or(Decimal::ZERO);
    let source_after =
        have.checked_sub(amount)
            .ok_or_else(|| LiteError::NumericValueOutOfRange {
                detail: format!("field '{field}': {have} - {amount} is out of the DECIMAL range"),
            })?;
    let dest_after =
        dest_balance
            .checked_add(amount)
            .ok_or_else(|| LiteError::NumericValueOutOfRange {
                detail: format!(
                    "field '{field}': {dest_balance} + {amount} is out of the DECIMAL range"
                ),
            })?;
    Ok((Value::Decimal(source_after), Value::Decimal(dest_after)))
}

/// The refusal of a source row that holds no number in `field`.
fn missing(collection: &str, field: &str) -> LiteError {
    LiteError::TypeMismatch {
        collection: collection.to_owned(),
        detail: format!("field '{field}' is not numeric or missing"),
    }
}

/// The refusal of a source balance below the amount.
fn insufficient(collection: &str, have: impl Display, need: impl Display) -> LiteError {
    LiteError::BadRequest {
        detail: format!(
            "Transfer: insufficient balance in '{collection}': source has {have}, need {need}"
        ),
    }
}

/// `field` as an exact decimal: `None` when absent, `TypeMismatch` when not
/// a number. A float converts through its shortest round-trip text, and
/// decimal text reads as its decimal.
fn decimal_field(
    collection: &str,
    row: &HashMap<String, Value>,
    field: &str,
) -> Result<Option<Decimal>, LiteError> {
    let parsed = match row.get(field) {
        None => return Ok(None),
        Some(Value::Decimal(d)) => Some(*d),
        Some(Value::Integer(i)) => Some(Decimal::from(*i)),
        Some(Value::Float(f)) => f.to_string().parse().ok(),
        Some(Value::String(text)) => text.trim().parse().ok(),
        Some(other) => {
            return Err(LiteError::TypeMismatch {
                collection: collection.to_owned(),
                detail: format!("field '{field}' is {}, not numeric", other.type_name()),
            });
        }
    };
    parsed.map(Some).ok_or_else(|| LiteError::TypeMismatch {
        collection: collection.to_owned(),
        detail: format!("field '{field}' does not hold a DECIMAL value"),
    })
}

/// `field` as f64: `None` when absent, `TypeMismatch` when not numeric.
fn numeric_field(
    collection: &str,
    row: &HashMap<String, Value>,
    field: &str,
) -> Result<Option<f64>, LiteError> {
    match row.get(field) {
        None => Ok(None),
        Some(Value::Float(f)) => Ok(Some(*f)),
        Some(Value::Integer(i)) => Ok(Some(*i as f64)),
        Some(other) => Err(LiteError::TypeMismatch {
            collection: collection.to_owned(),
            detail: format!("field '{field}' is {}, not numeric", other.type_name()),
        }),
    }
}

/// A whole-number balance stays an integer. Anything else is a float.
fn numeric_value(v: f64) -> Value {
    if v.fract() == 0.0 && v >= i64::MIN as f64 && v <= i64::MAX as f64 {
        Value::Integer(v as i64)
    } else {
        Value::Float(v)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::kv_ops::body::{decode_kv_map, encode_kv_map};

    fn int(v: i64) -> UpdateValue {
        UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(v)).expect("encode"))
    }

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    fn row(fields: &[(&str, i64)]) -> Vec<u8> {
        encode_kv_map(
            fields
                .iter()
                .map(|(k, v)| (k.to_string(), Value::Integer(*v)))
                .collect(),
        )
        .expect("encode row")
    }

    fn column(body: &[u8], name: &str) -> Option<Value> {
        decode_kv_map(body)
            .expect("decode")
            .expect("map body")
            .get(name)
            .cloned()
    }

    #[test]
    fn a_field_set_merges_into_a_typed_row() {
        let merged = merge_field_updates(
            "c",
            b"k1",
            Some(&row(&[("a", 1)])),
            &[("b".into(), int(2))],
            &crs(),
        )
        .expect("merge");
        assert_eq!(column(&merged, "a"), Some(Value::Integer(1)));
        assert_eq!(column(&merged, "b"), Some(Value::Integer(2)));
    }

    #[test]
    fn a_field_set_on_a_raw_body_is_a_type_mismatch() {
        for body in [b"first".as_slice(), b"1".as_slice()] {
            let err = merge_field_updates("c", b"k1", Some(body), &[("f".into(), int(1))], &crs())
                .expect_err("a raw body is not a hash");
            assert!(matches!(err, LiteError::TypeMismatch { .. }), "{err:?}");
        }
    }

    #[test]
    fn empty_update_bytes_set_null() {
        let merged = merge_field_updates(
            "c",
            b"k1",
            None,
            &[("f".into(), UpdateValue::Literal(Vec::new()))],
            &crs(),
        )
        .expect("merge");
        assert_eq!(column(&merged, "f"), Some(Value::Null));
    }

    #[test]
    fn field_set_expressions_read_pre_image_and_key() {
        use nodedb_query::expr::types::{BinaryOp, SqlExpr};
        let updates = vec![
            ("a".into(), UpdateValue::Expr(SqlExpr::Column("b".into()))),
            (
                "b".into(),
                UpdateValue::Expr(SqlExpr::BinaryOp {
                    left: Box::new(SqlExpr::Column("a".into())),
                    op: BinaryOp::Add,
                    right: Box::new(SqlExpr::Literal(Value::Integer(10))),
                }),
            ),
            (
                "key_copy".into(),
                UpdateValue::Expr(SqlExpr::Column("key".into())),
            ),
        ];
        let merged = merge_field_updates(
            "c",
            b"row-9",
            Some(&row(&[("a", 1), ("b", 2)])),
            &updates,
            &crs(),
        )
        .expect("merge");
        assert_eq!(column(&merged, "a"), Some(Value::Integer(2)));
        assert_eq!(column(&merged, "b"), Some(Value::Integer(11)));
        assert_eq!(
            column(&merged, "key_copy"),
            Some(Value::String("row-9".into()))
        );
    }

    fn float(amount: f64) -> TransferAmount {
        TransferAmount::Float(amount)
    }

    fn dec(text: &str) -> Decimal {
        text.parse().expect("decimal")
    }

    #[test]
    fn a_transfer_moves_an_integer_balance_and_keeps_it_integral() {
        let rows =
            compute_transfer("c", &row(&[("bal", 10)]), None, "bal", float(4.0)).expect("move");
        assert_eq!(column(&rows.source, "bal"), Some(Value::Integer(6)));
        assert_eq!(column(&rows.dest, "bal"), Some(Value::Integer(4)));
    }

    #[test]
    fn a_transfer_refuses_a_raw_side() {
        let err = compute_transfer("c", b"10", None, "bal", float(1.0)).expect_err("raw source");
        assert!(matches!(err, LiteError::TypeMismatch { .. }));
        let err = compute_transfer("c", &row(&[("bal", 10)]), Some(b"5"), "bal", float(1.0))
            .expect_err("raw destination");
        assert!(matches!(err, LiteError::TypeMismatch { .. }));
    }

    #[test]
    fn a_transfer_refuses_an_insufficient_balance() {
        let err = compute_transfer("c", &row(&[("bal", 1)]), None, "bal", float(5.0))
            .expect_err("too little");
        assert!(matches!(err, LiteError::BadRequest { .. }));
    }

    /// A decimal balance moves by the exact amount and stays a typed
    /// decimal on both sides.
    #[test]
    fn a_decimal_balance_moves_exactly_and_stays_typed() {
        let source = encode_kv_map(HashMap::from([(
            "bal".to_string(),
            Value::Decimal(dec("100.00")),
        )]))
        .expect("encode row");
        let dest = encode_kv_map(HashMap::from([(
            "bal".to_string(),
            Value::Decimal(dec("5.25")),
        )]))
        .expect("encode row");
        let rows = compute_transfer("c", &source, Some(&dest), "bal", float(30.1)).expect("move");
        assert_eq!(
            column(&rows.source, "bal"),
            Some(Value::Decimal(dec("69.90")))
        );
        assert_eq!(
            column(&rows.dest, "bal"),
            Some(Value::Decimal(dec("35.35")))
        );

        let exact = compute_transfer(
            "c",
            &row(&[("bal", 2)]),
            None,
            "bal",
            TransferAmount::Decimal(dec("0.25")),
        )
        .expect("move");
        assert!(
            matches!(column(&exact.source, "bal"), Some(Value::Decimal(d)) if d.to_string() == "1.75")
        );
    }
}
