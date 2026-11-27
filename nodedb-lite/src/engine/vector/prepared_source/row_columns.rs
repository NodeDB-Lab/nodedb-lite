// SPDX-License-Identifier: Apache-2.0
//! Vector source mutations of a typed row's VECTOR columns.
//!
//! Strict and columnar writes stage these into a [`PreparedVectorGroup`], so
//! the row and its vectors commit in one storage batch.

use nodedb_types::columnar::ColumnType;
use nodedb_types::value::Value;

use super::{PreparedVectorGroup, VectorSourceMutation, index_configured};
use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// Stage a row's VECTOR column values into `group`: each column holding a
/// vector upserts it as the node of `row_id`, replacing the node `row_id`
/// held before. A NULL value stages nothing. Every mutation carries
/// `ordinal`, the row write's system-time ordinal.
///
/// Fails with `DataException` for a value that is not a vector of the
/// column's width, before any column stages.
pub(crate) async fn stage_row_vectors<S: StorageEngine>(
    group: &mut PreparedVectorGroup<S>,
    collection: &str,
    row_id: &str,
    columns: &[nodedb_types::columnar::ColumnDef],
    values: &[Value],
    ordinal: i64,
) -> Result<(), LiteError> {
    let mut staged = Vec::new();
    for (col, value) in columns.iter().zip(values) {
        let ColumnType::Vector(dim) = &col.column_type else {
            continue;
        };
        if let Some(vector) = vector_value(collection, &col.name, value, *dim as usize)? {
            staged.push((VectorIndexKey::new(collection, &col.name), vector));
        }
    }
    for (key, vector) in staged {
        let mutation = VectorSourceMutation::Upsert {
            document_id: row_id.to_owned(),
            vector,
            ordinal,
        };
        group.push(key, vec![mutation], false).await?;
    }
    Ok(())
}

/// Stage the vector change of one strict row into `group`, from its image
/// `before` the statement to its image `after` it.
///
/// Each image is a row object keyed by column name. `None` names an absent row.
/// A column whose vector stays equal stages nothing. A new vector upserts the
/// node of `row_id`. A vector that leaves the row deletes the node from a
/// configured index. Every mutation carries `ordinal`.
///
/// Fails with `DataException` for a value that is not a vector of the
/// column's width, before any column stages.
pub(crate) async fn stage_row_vector_change<S: StorageEngine>(
    group: &mut PreparedVectorGroup<S>,
    vector_state: &VectorState<S>,
    change: RowVectorChange<'_>,
    ordinal: i64,
) -> Result<(), LiteError> {
    let RowVectorChange {
        collection,
        row_id,
        columns,
        before,
        after,
    } = change;
    let mut staged = Vec::new();
    for col in columns {
        let ColumnType::Vector(dim) = &col.column_type else {
            continue;
        };
        let old = present_field(before, &col.name);
        let new = present_field(after, &col.name);
        let key = VectorIndexKey::new(collection, &col.name);
        match new {
            Some(value) if old == Some(value) => {}
            Some(value) => {
                if let Some(vector) = vector_value(collection, &col.name, value, *dim as usize)? {
                    staged.push((key, Some(vector)));
                }
            }
            None if old.is_some() => staged.push((key, None)),
            None => {}
        }
    }
    for (key, vector) in staged {
        let mutation = match vector {
            Some(vector) => VectorSourceMutation::Upsert {
                document_id: row_id.to_owned(),
                vector,
                ordinal,
            },
            None => {
                // An index that was never configured holds no source row to remove.
                if !index_configured(vector_state, &key).await? {
                    continue;
                }
                VectorSourceMutation::Delete {
                    document_id: row_id.to_owned(),
                    ordinal,
                }
            }
        };
        group.push(key, vec![mutation], false).await?;
    }
    Ok(())
}

/// One strict row's images around a statement, for [`stage_row_vector_change`].
pub(crate) struct RowVectorChange<'a> {
    pub(crate) collection: &'a str,
    pub(crate) row_id: &'a str,
    pub(crate) columns: &'a [nodedb_types::columnar::ColumnDef],
    pub(crate) before: Option<&'a Value>,
    pub(crate) after: Option<&'a Value>,
}

/// The non-NULL value of field `name` in row object `row`.
fn present_field<'a>(row: Option<&'a Value>, name: &str) -> Option<&'a Value> {
    match row {
        Some(Value::Object(fields)) => fields.get(name).filter(|value| !value.is_null()),
        _ => None,
    }
}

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
