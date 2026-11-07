// SPDX-License-Identifier: Apache-2.0

//! Decoded column values.

use nodedb_types::value::Value;

/// Extract a single `Value` from a `DecodedColumn` at the given row index.
///
/// Returns `Value::Null` for rows whose validity bit is false.
pub(super) fn decoded_column_value(
    col: &nodedb_columnar::reader::DecodedColumn,
    row_idx: usize,
) -> Value {
    use nodedb_columnar::reader::DecodedColumn;
    match col {
        DecodedColumn::Int64 { values, valid } => {
            if *valid.get(row_idx).unwrap_or(&false) {
                Value::Integer(*values.get(row_idx).unwrap_or(&0))
            } else {
                Value::Null
            }
        }
        DecodedColumn::Float64 { values, valid } => {
            if *valid.get(row_idx).unwrap_or(&false) {
                Value::Float(*values.get(row_idx).unwrap_or(&0.0))
            } else {
                Value::Null
            }
        }
        DecodedColumn::Timestamp { values, valid } => {
            if *valid.get(row_idx).unwrap_or(&false) {
                Value::Integer(*values.get(row_idx).unwrap_or(&0))
            } else {
                Value::Null
            }
        }
        DecodedColumn::Bool { values, valid } => {
            if *valid.get(row_idx).unwrap_or(&false) {
                Value::Bool(*values.get(row_idx).unwrap_or(&false))
            } else {
                Value::Null
            }
        }
        DecodedColumn::Binary {
            data,
            offsets,
            valid,
        } => {
            if *valid.get(row_idx).unwrap_or(&false) && row_idx + 1 < offsets.len() {
                let start = offsets[row_idx] as usize;
                let end = offsets[row_idx + 1] as usize;
                if let Ok(s) = std::str::from_utf8(&data[start..end]) {
                    Value::String(s.to_string())
                } else {
                    Value::Bytes(data[start..end].to_vec())
                }
            } else {
                Value::Null
            }
        }
        DecodedColumn::DictEncoded {
            ids,
            dictionary,
            valid,
        } => {
            if *valid.get(row_idx).unwrap_or(&false) {
                let id = *ids.get(row_idx).unwrap_or(&0) as usize;
                dictionary
                    .get(id)
                    .map(|s| Value::String(s.clone()))
                    .unwrap_or(Value::Null)
            } else {
                Value::Null
            }
        }
    }
}
