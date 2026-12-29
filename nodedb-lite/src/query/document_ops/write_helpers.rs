// SPDX-License-Identifier: Apache-2.0
//! Shared helpers for the Document engine write handlers: the strict-schema
//! check and the reserved temporal slots of a strict row.

use nodedb_types::value::Value;

#[cfg(feature = "sql")]
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "sql")]
use crate::storage::engine::StorageEngine;

/// Check whether the strict engine has a schema for this collection.
#[cfg(feature = "sql")]
pub(crate) fn is_strict<S: StorageEngine>(engine: &LiteQueryEngine<S>, collection: &str) -> bool {
    engine.strict.schema(collection).is_some()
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

    /// The row in schema column order, NULL where `fields` omits a column,
    /// with its temporal slots defaulted.
    fn fields_to_values(fields: &[(String, Value)], schema: &StrictSchema) -> Vec<Value> {
        let mut values: Vec<Value> = schema
            .columns
            .iter()
            .map(|column| {
                fields
                    .iter()
                    .find(|(name, _)| *name == column.name)
                    .map_or(Value::Null, |(_, value)| value.clone())
            })
            .collect();
        default_temporal_slots(schema, &mut values);
        values
    }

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
