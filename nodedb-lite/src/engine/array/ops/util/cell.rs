// SPDX-License-Identifier: Apache-2.0

//! Conversions between `nodedb_array` cell types and `nodedb_types::Value`.

use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::cell_value::widen_f32;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::NdbDateTime;
use nodedb_types::value::Value;

use crate::error::LiteError;

/// Convert an array engine `CellValue` into the public `Value` type used
/// in `QueryResult` rows. A narrow integer widens to `Integer`, and a
/// `FLOAT32` widens to the `Float` that prints as the same decimal.
pub fn cell_value_to_value(cv: CellValue) -> Value {
    match cv {
        CellValue::Int64(i) => Value::Integer(i),
        CellValue::Int8(i) => Value::Integer(i64::from(i)),
        CellValue::UInt8(i) => Value::Integer(i64::from(i)),
        CellValue::Int16(i) => Value::Integer(i64::from(i)),
        CellValue::UInt16(i) => Value::Integer(i64::from(i)),
        CellValue::Int32(i) => Value::Integer(i64::from(i)),
        CellValue::UInt32(i) => Value::Integer(i64::from(i)),
        CellValue::Float64(f) => Value::Float(f),
        CellValue::Float32(f) => Value::Float(widen_f32(f)),
        CellValue::String(s) => Value::String(s),
        CellValue::Bytes(b) => Value::Bytes(b),
        CellValue::Null => Value::Null,
    }
}

/// Convert a coordinate into the `Value` a result row carries. A
/// `TIMESTAMP` coordinate is an instant, as Origin answers it.
pub fn coord_value_to_value(array: &str, cv: &CoordValue) -> Result<Value, LiteError> {
    Ok(match cv {
        CoordValue::Int64(i) => Value::Integer(*i),
        CoordValue::Float64(f) => Value::Float(*f),
        CoordValue::String(s) => Value::String(s.clone()),
        CoordValue::TimestampMs(ms) => {
            let instant = NdbDateTime::from_millis(*ms).map_err(|e| LiteError::DataException {
                detail: format!("array '{array}': timestamp coordinate {ms} ms: {e}"),
            })?;
            Value::NaiveDateTime(instant)
        }
    })
}
