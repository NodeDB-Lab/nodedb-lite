// SPDX-License-Identifier: Apache-2.0
//! Opaque native primary-key identities with checked point hydration.

use super::{
    prepared::PreparedColumnarMutation, segments::columnar_err_to_lite, state::ColumnarEngine,
};
use crate::{error::LiteError, storage::engine::StorageEngine};
use nodedb_types::{
    Value,
    columnar::{ColumnDef, ColumnarSchema},
};
use std::collections::BTreeMap;

pub(crate) fn storage_id_for_encoded_key(key: &[u8]) -> String {
    crate::index::key::doc_id_of_key(key)
}

/// The primary key of `row` under `columns`, as `MutationEngine::delete`
/// and `MutationEngine::update` take it.
///
/// A one-column key is that column's value. A composite key is a
/// `Value::Array` of every key column, in schema order.
pub(crate) fn key_of_row(columns: &[ColumnDef], row: &[Value]) -> Value {
    let mut components: Vec<Value> = columns
        .iter()
        .zip(row)
        .filter(|(column, _)| column.primary_key)
        .map(|(_, value)| value.clone())
        .collect();
    match components.len() {
        1 => components.pop().unwrap_or(Value::Null),
        _ => Value::Array(components),
    }
}

pub(super) fn encoded_key(schema: &ColumnarSchema, row: &[Value]) -> Result<Vec<u8>, LiteError> {
    if row.len() != schema.columns.len() {
        return Err(LiteError::BadRequest {
            detail: format!(
                "columnar identity requires {} cells, received {}",
                schema.columns.len(),
                row.len()
            ),
        });
    }
    let components = schema
        .columns
        .iter()
        .zip(row)
        .filter(|(column, _)| column.primary_key)
        .map(|(column, value)| {
            if matches!(value, Value::Null) {
                Err(LiteError::BadRequest {
                    detail: format!("columnar identity primary key '{}' is NULL", column.name),
                })
            } else {
                Ok(value)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    match components.as_slice() {
        [] => Err(LiteError::BadRequest {
            detail: "columnar identity requires a primary key".into(),
        }),
        [value] => Ok(nodedb_columnar::pk_index::encode_pk(value)),
        values => Ok(nodedb_columnar::pk_index::encode_composite_pk(values)),
    }
}

/// Encode the typed primary-key `components` of `schema`, in schema order.
///
/// Fails with `BadRequest` when the count differs from the schema's primary
/// key columns, or when a component is NULL.
pub(super) fn encoded_key_of_components(
    schema: &ColumnarSchema,
    collection: &str,
    components: &[Value],
) -> Result<Vec<u8>, LiteError> {
    let expected = schema
        .columns
        .iter()
        .filter(|column| column.primary_key)
        .count();
    if components.len() != expected {
        return Err(LiteError::BadRequest {
            detail: format!(
                "columnar key for '{collection}' requires {expected} components, received {}",
                components.len()
            ),
        });
    }
    let mut row = vec![Value::Null; schema.columns.len()];
    for ((index, _), value) in schema
        .columns
        .iter()
        .enumerate()
        .filter(|(_, column)| column.primary_key)
        .zip(components)
    {
        row[index] = value.clone();
    }
    encoded_key(schema, &row)
}

impl PreparedColumnarMutation {
    pub(crate) fn storage_id_for_row(
        &self,
        collection: &str,
        row: &[Value],
    ) -> Result<String, LiteError> {
        Ok(storage_id_for_encoded_key(
            &super::upsert_lookup::checked_key(&self.candidate, collection, row)?,
        ))
    }
}

impl<S: StorageEngine> ColumnarEngine<S> {
    pub(crate) fn storage_id_for_row(
        &self,
        collection: &str,
        row: &[Value],
    ) -> Result<String, LiteError> {
        let state = self.state_for_read(collection)?;
        Ok(storage_id_for_encoded_key(
            &super::upsert_lookup::checked_key(&state, collection, row)?,
        ))
    }

    /// Encode every typed primary-key component in schema order.
    pub(crate) fn storage_id_for_key(
        &self,
        collection: &str,
        components: &[Value],
    ) -> Result<String, LiteError> {
        let state = self.state_for_read(collection)?;
        Ok(storage_id_for_encoded_key(&encoded_key_of_components(
            state.mutation.schema(),
            collection,
            components,
        )?))
    }

    /// Hydrate an internal opaque identity using its exact native key bytes.
    pub(crate) async fn get_by_storage_id(
        &self,
        collection: &str,
        id: &str,
    ) -> Result<Option<Vec<Value>>, LiteError> {
        let key = crate::index::key::key_of_doc_id(id).ok_or_else(|| LiteError::BadRequest {
            detail: format!("columnar storage identity '{id}' in '{collection}' is malformed"),
        })?;
        let (_lease, state) = if crate::storage::snapshot_scope::in_snapshot_scope() {
            (None, self.state_for_read(collection)?)
        } else {
            let lease = self.preparation_lease(collection).await?;
            let state = Self::read_state(&self.lookup(collection)?)?;
            (Some(lease), state)
        };
        let Some(location) = state.mutation.pk_index().get(&key).copied() else {
            return Ok(None);
        };
        if state.mutation.sys_from_at(location).is_none()
            || !state.mutation.row_visible(
                location.segment_id,
                location.row_index,
                nodedb_columnar::VersionCut::Current,
            )
        {
            return Err(LiteError::Storage {
                detail: format!(
                    "columnar storage identity '{id}' in '{collection}' binds an unstamped or ended row"
                ),
            });
        }
        if location.segment_id == state.mutation.memtable_segment_id() {
            let row = state
                .mutation
                .lookup_memtable_row_by_pk(&key)
                .map_err(columnar_err_to_lite)?
                .ok_or_else(|| LiteError::Storage {
                    detail: format!(
                        "columnar storage identity '{id}' in '{collection}' binds an unreadable memtable row"
                    ),
                })?;
            if encoded_key(state.mutation.schema(), &row)? != key {
                return Err(LiteError::Storage {
                    detail: format!(
                        "columnar storage identity '{id}' in '{collection}' contradicts its row"
                    ),
                });
            }
            self.commits.check_readable()?;
            return Ok(Some(row));
        }
        let meta = state
            .segments
            .iter()
            .find(|meta| u64::from(meta.segment_id) == location.segment_id)
            .ok_or_else(|| LiteError::Storage {
                detail: format!(
                    "columnar storage identity '{id}' in '{collection}' binds a missing segment"
                ),
            })?;
        let schema = state.mutation.schema();
        let profile = state.profile_tag();
        let mut requested = BTreeMap::new();
        requested.insert(key.clone(), location);
        let mut rows = super::upsert_lookup::read_segment_rows(
            self.storage.as_ref(),
            collection,
            meta,
            profile,
            schema,
            requested,
        )
        .await?;
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            pin.check_collection(collection)?;
        }
        let (_, row) = rows.pop().ok_or_else(|| LiteError::Storage {
            detail: format!(
                "columnar storage identity '{id}' in '{collection}' binds a missing row"
            ),
        })?;
        if encoded_key(schema, &row)? != key {
            return Err(LiteError::Storage {
                detail: format!(
                    "columnar storage identity '{id}' in '{collection}' contradicts its flushed row"
                ),
            });
        }
        self.commits.check_readable()?;
        Ok(Some(row))
    }
}
