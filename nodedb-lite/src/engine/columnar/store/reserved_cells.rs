// SPDX-License-Identifier: Apache-2.0
//! The three audit columns a bitemporal columnar collection owns.
//!
//! A bitemporal schema holds `_ts_system`, `_ts_valid_from` and
//! `_ts_valid_until` at positions 0, 1 and 2, once each, as required
//! `Int64`. A declared column of a reserved name is replaced. Every write
//! stamps `_ts_system` with the version's system ordinal. A row that names
//! no valid bound stores the open interval `[i64::MIN, i64::MAX)`.

use nodedb_types::Value;
use nodedb_types::columnar::schema::{TS_AUDIT_COLUMNS, TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

use crate::error::LiteError;

/// `schema` with the audit columns at positions 0, 1 and 2 when
/// `bitemporal`. A schema without valid time is returned unchanged.
pub(super) fn with_audit_columns(
    schema: ColumnarSchema,
    bitemporal: bool,
) -> Result<ColumnarSchema, LiteError> {
    if !bitemporal {
        return Ok(schema);
    }
    let ColumnarSchema { columns, version } = schema;
    let mut normalized: Vec<ColumnDef> = TS_AUDIT_COLUMNS
        .iter()
        .map(|name| ColumnDef::required(*name, ColumnType::Int64))
        .collect();
    normalized.extend(
        columns
            .into_iter()
            .filter(|column| !TS_AUDIT_COLUMNS.contains(&column.name.as_str())),
    );
    let mut schema =
        ColumnarSchema::new(normalized).map_err(|error| LiteError::Query(error.to_string()))?;
    schema.version = version;
    Ok(schema)
}

/// Stamp `row`'s audit cells before it is stored as the version written at
/// `stamp`. `_ts_system` takes `stamp`. On a `bitemporal` collection a null
/// valid bound takes the open end. A schema without audit columns leaves
/// `row` unchanged.
pub(super) fn stamp_audit_cells(
    schema: &ColumnarSchema,
    bitemporal: bool,
    collection: &str,
    row: &mut [Value],
    stamp: i64,
) -> Result<(), LiteError> {
    for (name, index, open) in [
        (TS_SYSTEM, schema.ts_system_idx(), None),
        (TS_VALID_FROM, schema.ts_valid_from_idx(), Some(i64::MIN)),
        (TS_VALID_UNTIL, schema.ts_valid_until_idx(), Some(i64::MAX)),
    ] {
        let Some(index) = index else {
            continue;
        };
        let cell = row.get_mut(index).ok_or_else(|| LiteError::BadRequest {
            detail: format!(
                "a row written to columnar collection '{collection}' omits its {name} cell"
            ),
        })?;
        match open {
            None => *cell = Value::Integer(stamp),
            Some(open) if bitemporal && matches!(cell, Value::Null) => {
                *cell = Value::Integer(open);
            }
            Some(_) => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(schema: &ColumnarSchema) -> Vec<&str> {
        schema.columns.iter().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn bitemporal_schema_takes_the_audit_columns_first_and_once() {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable(TS_VALID_FROM, ColumnType::String),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .unwrap();
        let schema = with_audit_columns(schema, true).unwrap();
        assert_eq!(
            names(&schema),
            vec![TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL, "id", "v"]
        );
        for column in &schema.columns[..3] {
            assert_eq!(column.column_type, ColumnType::Int64);
            assert!(!column.nullable);
        }
        let again = with_audit_columns(schema.clone(), true).unwrap();
        assert_eq!(names(&again), names(&schema));
    }

    #[test]
    fn plain_schema_is_unchanged() {
        let schema =
            ColumnarSchema::new(vec![ColumnDef::required("v", ColumnType::Int64)]).unwrap();
        assert_eq!(
            names(&with_audit_columns(schema, false).unwrap()),
            vec!["v"]
        );
    }

    #[test]
    fn audit_cells_take_the_stamp_and_open_bounds() {
        let schema = with_audit_columns(
            ColumnarSchema::new(vec![ColumnDef::required("v", ColumnType::Int64)]).unwrap(),
            true,
        )
        .unwrap();
        let mut row = vec![Value::Null, Value::Null, Value::Null, Value::Integer(1)];
        stamp_audit_cells(&schema, true, "c", &mut row, 42).unwrap();
        assert_eq!(
            row,
            vec![
                Value::Integer(42),
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX),
                Value::Integer(1)
            ]
        );
        let mut named = vec![
            Value::Integer(7),
            Value::Integer(100),
            Value::Integer(200),
            Value::Integer(1),
        ];
        stamp_audit_cells(&schema, true, "c", &mut named, 43).unwrap();
        assert_eq!(
            named[..3],
            [Value::Integer(43), Value::Integer(100), Value::Integer(200)]
        );
    }
}
