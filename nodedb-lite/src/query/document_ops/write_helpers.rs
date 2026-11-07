// SPDX-License-Identifier: Apache-2.0
//! Shared helpers for the Document engine write handlers: result shapes,
//! strict-schema lookup, and payload decoding.

use std::collections::HashMap;

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Check whether the strict engine has a schema for this collection.
pub(crate) fn is_strict<S: StorageEngine>(engine: &LiteQueryEngine<S>, collection: &str) -> bool {
    engine.strict.schema(collection).is_some()
}

pub(super) fn affected(n: u64, command: &'static str) -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: n,
        command: Some(command.into()),
    }
}

pub(super) fn strict_schema<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<nodedb_types::columnar::StrictSchema, LiteError> {
    engine
        .strict
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", collection))
}

/// Decode msgpack document bytes into `(field_name, Value)` pairs.
pub(super) fn decode_strict_fields(value_bytes: &[u8]) -> Result<Vec<(String, Value)>, LiteError> {
    let val: Value = zerompk::from_msgpack(value_bytes).map_err(|e| LiteError::Serialization {
        detail: format!("decode strict document: {e}"),
    })?;
    match val {
        Value::Object(map) => Ok(map.into_iter().collect()),
        _ => Err(LiteError::BadRequest {
            detail: "strict document payload must be a msgpack-encoded object".into(),
        }),
    }
}

/// Build a `Vec<Value>` in schema column order from a field map.
pub(super) fn fields_to_values(
    fields: &[(String, Value)],
    schema: &nodedb_types::columnar::StrictSchema,
) -> Vec<Value> {
    let map: HashMap<&str, &Value> = fields.iter().map(|(k, v)| (k.as_str(), v)).collect();
    let mut values: Vec<Value> = schema
        .columns
        .iter()
        .map(|c| {
            map.get(c.name.as_str())
                .copied()
                .cloned()
                .unwrap_or(Value::Null)
        })
        .collect();
    default_temporal_slots(schema, &mut values);
    values
}

/// Populate reserved temporal slots after either SQL coercion or document mapping.
pub(crate) fn default_temporal_slots(
    schema: &nodedb_types::columnar::StrictSchema,
    values: &mut [Value],
) {
    use nodedb_types::columnar::{
        BITEMPORAL_SYSTEM_FROM, BITEMPORAL_VALID_FROM, BITEMPORAL_VALID_UNTIL,
    };
    if !schema.bitemporal {
        return;
    }
    // Origin supplies these bounds separately from the document payload.
    for (column, value) in schema.columns.iter().zip(values) {
        if !matches!(value, Value::Null) {
            continue;
        }
        let bound = match column.name.as_str() {
            BITEMPORAL_SYSTEM_FROM => 0,
            BITEMPORAL_VALID_FROM => i64::MIN,
            BITEMPORAL_VALID_UNTIL => i64::MAX,
            _ => continue,
        };
        *value = Value::Integer(bound);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::columnar::{
        BITEMPORAL_VALID_FROM, BITEMPORAL_VALID_UNTIL, ColumnDef, ColumnType, StrictSchema,
    };

    fn schema() -> StrictSchema {
        StrictSchema::new_bitemporal(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("body", ColumnType::String),
        ])
        .expect("schema")
    }

    #[test]
    fn omitted_temporal_slots_receive_open_valid_bounds() {
        let fields = vec![
            ("id".into(), Value::String("d".into())),
            ("body".into(), Value::String("alpha".into())),
        ];
        let schema = schema();
        let values = fields_to_values(&fields, &schema);
        assert_eq!(
            &values[..3],
            [
                Value::Integer(0),
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX)
            ]
        );
        nodedb_strict::TupleEncoder::new(&schema)
            .encode(&values)
            .expect("encodable temporal row");
    }

    #[test]
    fn explicit_valid_bounds_survive_temporal_defaults() {
        let fields = vec![
            (BITEMPORAL_VALID_FROM.into(), Value::Integer(100)),
            (BITEMPORAL_VALID_UNTIL.into(), Value::Integer(200)),
        ];
        let values = fields_to_values(&fields, &schema());
        assert_eq!(&values[1..3], [Value::Integer(100), Value::Integer(200)]);
    }

    #[test]
    fn null_temporal_slots_receive_bounds_without_defaulting_user_columns() {
        let fields = vec![
            ("id".into(), Value::String("d".into())),
            (BITEMPORAL_VALID_FROM.into(), Value::Null),
        ];
        let schema = schema();
        let values = fields_to_values(&fields, &schema);
        assert_eq!(values[1], Value::Integer(i64::MIN));
        assert_eq!(values[4], Value::Null);
        assert!(matches!(
            nodedb_strict::TupleEncoder::new(&schema).encode(&values),
            Err(nodedb_strict::StrictError::NullViolation(column)) if column == "body"
        ));
    }

    #[test]
    fn ordinary_required_columns_keep_missing_value_errors() {
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("body", ColumnType::Int64),
        ])
        .expect("schema");
        let values = fields_to_values(&[("id".into(), Value::String("d".into()))], &schema);
        assert_eq!(values[1], Value::Null);
        assert!(matches!(
            nodedb_strict::TupleEncoder::new(&schema).encode(&values),
            Err(nodedb_strict::StrictError::NullViolation(column)) if column == "body"
        ));
    }
}
