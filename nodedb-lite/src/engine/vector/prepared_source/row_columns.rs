// SPDX-License-Identifier: Apache-2.0
//! The VECTOR columns of a typed row.
//!
//! Strict and columnar writes derive their vector node changes in the query
//! layer and check each value with [`vector_value`].

use nodedb_types::columnar::ColumnType;
use nodedb_types::value::Value;

use crate::error::LiteError;

/// Whether `columns` holds a VECTOR column.
pub(crate) fn has_vector_column(columns: &[nodedb_types::columnar::ColumnDef]) -> bool {
    columns
        .iter()
        .any(|col| matches!(col.column_type, ColumnType::Vector(_)))
}

/// The vector a VECTOR column value holds: an array of numbers or packed
/// little-endian f32 bytes, exactly `dim` wide. `None` for NULL.
pub(crate) fn vector_value(
    collection: &str,
    column: &str,
    value: &Value,
    dim: usize,
) -> Result<Option<Vec<f32>>, LiteError> {
    let vector: Vec<f32> = match value {
        Value::Null => return Ok(None),
        Value::Array(arr) => arr
            .iter()
            .map(|v| match v {
                Value::Float(f) => Ok(*f as f32),
                Value::Integer(n) => Ok(*n as f32),
                other => Err(LiteError::DataException {
                    detail: format!(
                        "vector column '{column}' of '{collection}' holds a non-numeric \
                         component: {other:?}"
                    ),
                }),
            })
            .collect::<Result<_, _>>()?,
        Value::Bytes(b) => {
            let (chunks, rest) = b.as_chunks::<4>();
            if !rest.is_empty() {
                return Err(LiteError::DataException {
                    detail: format!(
                        "vector column '{column}' of '{collection}' holds {} bytes, \
                         not a multiple of 4",
                        b.len()
                    ),
                });
            }
            chunks.iter().map(|c| f32::from_le_bytes(*c)).collect()
        }
        other => {
            return Err(LiteError::DataException {
                detail: format!(
                    "vector column '{column}' of '{collection}' holds a non-vector value: \
                     {other:?}"
                ),
            });
        }
    };
    nodedb_vector::error::check_dim(dim, vector.len())?;
    Ok(Some(vector))
}
