// SPDX-License-Identifier: Apache-2.0

//! The value a declared column stores, on every declared write.
//!
//! Strict, columnar and schemaless columns run one rule. A value bound for
//! an integer, float or decimal column is first read as a number of that
//! family. The shared planner rule then checks the declared width: a
//! `SMALLINT` or `INTEGER` bounds an integer, a `REAL` refuses a finite
//! value past `f32`, and a `DECIMAL(p,s)` rounds half away from zero to `s`
//! digits and refuses more than `p - s` integer digits. Every other column
//! type takes the planner's literal rule.
//!
//! A refusal carries the SQLSTATE PostgreSQL gives the same assignment:
//! `22003` for a value past the range, `22P02` for text that spells no
//! number, and `42804` for a value of another kind.

use nodedb_sql::planner::declared_type_coerce::coerce_write_literal;
use nodedb_sql::types::{ColumnInfo, SqlValue};
use nodedb_types::columnar::ColumnType;
use nodedb_types::value::Value;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::error::LiteError;

use super::coerce::{coerce_sql_value, value_literal};

/// The value declared column `column` of type `column_type` stores for
/// `value`. `NULL` passes through.
///
/// `column` is a non-key column. A key column keeps its value as written.
pub(crate) fn coerce_declared_value(
    column: &ColumnInfo,
    column_type: &ColumnType,
    value: Value,
) -> Result<Value, LiteError> {
    if matches!(value, Value::Null) {
        return Ok(Value::Null);
    }
    let name = column.name.as_str();
    let literal = match column_type {
        ColumnType::Int64 => SqlValue::Int(integer(name, value)?),
        ColumnType::Float64 => SqlValue::Float(float(name, value)?),
        ColumnType::Decimal(_) => SqlValue::Decimal(decimal(name, value)?),
        _ => match value_literal(&value) {
            Some(literal) => literal,
            None => return Ok(value),
        },
    };
    let literal = coerce_write_literal(column, literal)?;
    coerce_sql_value(&literal, column_type)
}

/// `value` as the integer an `INT` column stores. A whole float or decimal
/// in the `i64` range converts. A fraction is the wrong kind, and a whole
/// number past `i64` is out of range.
fn integer(column: &str, value: Value) -> Result<i64, LiteError> {
    match value {
        Value::Integer(n) => Ok(n),
        Value::Float(f) => whole_float(f).ok_or_else(|| {
            if f.is_finite() && f.fract() != 0.0 {
                not_whole(column, &f.to_string())
            } else {
                out_of_range(column, &f.to_string(), "INT")
            }
        }),
        Value::Decimal(d) if !d.is_integer() => Err(not_whole(column, &d.to_string())),
        Value::Decimal(d) => d
            .to_i64()
            .ok_or_else(|| out_of_range(column, &d.to_string(), "INT")),
        Value::String(text) => text
            .trim()
            .parse::<i64>()
            .map_err(|error| match error.kind() {
                std::num::IntErrorKind::PosOverflow | std::num::IntErrorKind::NegOverflow => {
                    out_of_range(column, &text, "INT")
                }
                _ => invalid_text(column, &text, "INT"),
            }),
        other => Err(wrong_kind(column, &other, "INT")),
    }
}

/// `value` as the float a `FLOAT` column stores.
fn float(column: &str, value: Value) -> Result<f64, LiteError> {
    match value {
        Value::Float(f) => Ok(f),
        Value::Integer(n) => Ok(n as f64),
        Value::Decimal(d) => d
            .to_f64()
            .ok_or_else(|| out_of_range(column, &d.to_string(), "FLOAT")),
        Value::String(text) => text
            .trim()
            .parse::<f64>()
            .map_err(|_| invalid_text(column, &text, "FLOAT")),
        other => Err(wrong_kind(column, &other, "FLOAT")),
    }
}

/// `value` as the exact decimal a `DECIMAL` column fits. Text reads in plain
/// or scientific notation. A float with no decimal image is out of range.
fn decimal(column: &str, value: Value) -> Result<Decimal, LiteError> {
    match value {
        Value::Decimal(d) => Ok(d),
        Value::Integer(n) => Ok(Decimal::from(n)),
        Value::Float(f) => {
            Decimal::try_from(f).map_err(|_| out_of_range(column, &f.to_string(), "DECIMAL"))
        }
        Value::String(text) => {
            let trimmed = text.trim();
            match trimmed.parse::<Decimal>() {
                Ok(d) => Ok(d),
                Err(
                    rust_decimal::Error::ExceedsMaximumPossibleValue
                    | rust_decimal::Error::LessThanMinimumPossibleValue,
                ) => Err(out_of_range(column, &text, "DECIMAL")),
                Err(_) => Decimal::from_scientific(trimmed)
                    .map_err(|_| invalid_text(column, &text, "DECIMAL")),
            }
        }
        other => Err(wrong_kind(column, &other, "DECIMAL")),
    }
}

/// The `i64` a float names when it is a whole number in the `i64` range.
fn whole_float(f: f64) -> Option<i64> {
    // 2^63 is the first float past `i64::MAX`. `i64::MIN` is exactly -2^63.
    const BOUND: f64 = 9_223_372_036_854_775_808.0;
    (f.fract() == 0.0 && (-BOUND..BOUND).contains(&f)).then_some(f as i64)
}

/// A value past the range of `declared`: SQLSTATE `22003`.
fn out_of_range(column: &str, value: &str, declared: &str) -> LiteError {
    LiteError::NumericValueOutOfRange {
        detail: format!("value {value} is out of range for column '{column}' of type {declared}"),
    }
}

/// Text that spells no `declared` value: SQLSTATE `22P02`.
fn invalid_text(column: &str, text: &str, declared: &str) -> LiteError {
    LiteError::InvalidTextRepresentation {
        detail: format!("column '{column}': cannot parse '{text}' as {declared}"),
    }
}

/// A fraction bound for an integer column: SQLSTATE `42804`.
fn not_whole(column: &str, value: &str) -> LiteError {
    LiteError::DatatypeMismatch {
        detail: format!("column '{column}': {value} is not a whole number, expected INT"),
    }
}

/// A value of a kind `declared` does not hold: SQLSTATE `42804`.
fn wrong_kind(column: &str, value: &Value, declared: &str) -> LiteError {
    LiteError::DatatypeMismatch {
        detail: format!("column '{column}': expected {declared}, got {value:?}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The column `c` declared as `declared`, with its stored type.
    fn coerced(declared: &str, value: Value) -> Result<Value, LiteError> {
        let column = nodedb_physical::physical_plan::DeclaredColumn::from_declared("c", declared)
            .expect("a numeric declaration");
        let info = crate::query::catalog_columns::declared_column_info("c", declared);
        coerce_declared_value(&info, &column.column_type, value)
    }

    fn decimal_value(text: &str) -> Value {
        Value::Decimal(text.parse().expect("decimal literal"))
    }

    fn decimal_text(value: &Value) -> String {
        match value {
            Value::Decimal(d) => d.to_string(),
            other => format!("{other:?}"),
        }
    }

    /// A `DECIMAL(p,s)` value rounds half away from zero to `s` digits, and
    /// one with more than `p - s` integer digits is out of range.
    #[test]
    fn declared_decimal_fits_its_typmod() {
        for (given, stored) in [
            (decimal_value("1.005"), "1.01"),
            (decimal_value("2.675"), "2.68"),
            (Value::Integer(1), "1.00"),
            (Value::String("1.5".into()), "1.50"),
        ] {
            let fitted = coerced("DECIMAL(5,2)", given).expect("fits");
            assert_eq!(decimal_text(&fitted), stored);
        }
        let error = coerced("DECIMAL(5,2)", decimal_value("123456.789")).expect_err("too wide");
        assert!(
            matches!(&error, LiteError::NumericValueOutOfRange { detail }
                if detail.starts_with("column 'c': ")),
            "{error:?}"
        );
    }

    /// A plain `DECIMAL` stores a float as the exact decimal and keeps every
    /// digit of a decimal.
    #[test]
    fn plain_decimal_stores_a_decimal() {
        assert_eq!(
            coerced("DECIMAL", Value::Float(1.5)).expect("coerce"),
            Value::Decimal(Decimal::new(15, 1))
        );
        let wide = "1234567890123456789.123456789";
        let stored = coerced("DECIMAL", decimal_value(wide)).expect("coerce");
        assert_eq!(decimal_text(&stored), wide);
        let error = coerced("DECIMAL", Value::Float(f64::NAN)).expect_err("NaN");
        assert!(
            matches!(error, LiteError::NumericValueOutOfRange { .. }),
            "{error:?}"
        );
    }

    /// A value past a declared `SMALLINT` or `REAL` is out of range.
    #[test]
    fn declared_width_bounds_the_value() {
        assert_eq!(
            coerced("SMALLINT", Value::Integer(32767)).expect("fits"),
            Value::Integer(32767)
        );
        let error = coerced("INT2", Value::Integer(40000)).expect_err("past int2");
        assert!(
            matches!(&error, LiteError::NumericValueOutOfRange { detail }
                if detail == "value 40000 is out of range for column 'c' of type smallint"),
            "{error:?}"
        );
        let error = coerced("REAL", Value::Float(1e39)).expect_err("past f32");
        assert!(
            matches!(error, LiteError::NumericValueOutOfRange { .. }),
            "{error:?}"
        );
        assert_eq!(
            coerced("REAL", Value::Integer(2)).expect("widens"),
            Value::Float(2.0)
        );
    }

    /// An integer column takes a whole float or decimal, and refuses a
    /// fraction as the wrong kind and a magnitude past `i64` as out of range.
    #[test]
    fn integer_column_takes_whole_numbers() {
        assert_eq!(
            coerced("INT", Value::Float(4.0)).expect("whole"),
            Value::Integer(4)
        );
        assert_eq!(
            coerced("INT", decimal_value("3.0")).expect("whole"),
            Value::Integer(3)
        );
        assert_eq!(
            coerced("INT", Value::String(" 12 ".into())).expect("text"),
            Value::Integer(12)
        );
        let error = coerced("INT", Value::Float(2.5)).expect_err("a fraction");
        assert!(
            matches!(&error, LiteError::DatatypeMismatch { detail }
                if detail == "column 'c': 2.5 is not a whole number, expected INT"),
            "{error:?}"
        );
        let error = coerced("BIGINT", Value::Float(1e19)).expect_err("past i64");
        assert!(
            matches!(error, LiteError::NumericValueOutOfRange { .. }),
            "{error:?}"
        );
        let error =
            coerced("BIGINT", Value::String("99999999999999999999".into())).expect_err("past i64");
        assert!(
            matches!(error, LiteError::NumericValueOutOfRange { .. }),
            "{error:?}"
        );
    }

    /// A numeric column refuses a value of another kind and text that spells
    /// no number. `NULL` passes through.
    #[test]
    fn numeric_column_refuses_another_kind() {
        let error = coerced("INT", Value::Bool(true)).expect_err("a boolean");
        assert!(
            matches!(&error, LiteError::DatatypeMismatch { detail }
                if detail.starts_with("column 'c': expected INT")),
            "{error:?}"
        );
        let error = coerced("DOUBLE", Value::Array(vec![Value::Integer(1)])).expect_err("array");
        assert!(
            matches!(error, LiteError::DatatypeMismatch { .. }),
            "{error:?}"
        );
        for (declared, name) in [("DECIMAL", "DECIMAL"), ("INT", "INT"), ("REAL", "FLOAT")] {
            let error = coerced(declared, Value::String("abc".into())).expect_err("text");
            let want = format!("column 'c': cannot parse 'abc' as {name}");
            assert!(
                matches!(&error, LiteError::InvalidTextRepresentation { detail } if *detail == want),
                "{declared}: {error:?}"
            );
        }
        for declared in ["INT", "REAL", "DECIMAL(5,2)", "DECIMAL"] {
            assert_eq!(
                coerced(declared, Value::Null).expect("null"),
                Value::Null,
                "{declared}"
            );
        }
    }
}
