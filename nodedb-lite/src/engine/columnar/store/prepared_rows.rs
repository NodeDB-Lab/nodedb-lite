// SPDX-License-Identifier: Apache-2.0
//! Checked row selection and complete-key mutations on a retained candidate.

use std::collections::{HashMap, HashSet};

use nodedb_types::Value;
use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema};

use super::identity::{encoded_key_of_components, storage_id_for_encoded_key};
use super::prepared::{ColumnarRowEffect, PreparedColumnarMutation};
use super::segments::columnar_err_to_lite;
use super::upsert_lookup::{checked_key, load_flushed_rows, stored_row};
use crate::{error::LiteError, storage::engine::StorageEngine};

impl PreparedColumnarMutation {
    pub(super) fn record_written(
        &mut self,
        collection: &str,
        row: &[Value],
    ) -> Result<(), LiteError> {
        let key = checked_key(&self.candidate, collection, row)?;
        let location = self
            .candidate
            .mutation
            .pk_index()
            .get(&key)
            .copied()
            .ok_or_else(|| LiteError::Storage {
                detail: format!("columnar candidate for '{collection}' lost its appended key"),
            })?;
        let ordinal = self
            .candidate
            .mutation
            .sys_from_at(location)
            .ok_or_else(|| LiteError::Storage {
                detail: format!("columnar candidate for '{collection}' appended an unstamped row"),
            })?;
        self.effects
            .push(row_effect(&self.candidate, row, ordinal, false)?);
        Ok(())
    }

    pub(crate) fn schema(&self) -> &ColumnarSchema {
        self.candidate.mutation.schema()
    }

    /// The current image of each row of this candidate that one of `rows`
    /// names by primary key, by storage id. A key with no current row has
    /// no entry.
    ///
    /// A write reads these before it changes the rows, so a derived index
    /// moves its entries from them. Fails with `NotNullViolation` for a row
    /// with a NULL key component.
    pub(crate) async fn current_images<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
        rows: &[Vec<Value>],
    ) -> Result<HashMap<String, Vec<Value>>, LiteError> {
        let mut seen = HashSet::with_capacity(rows.len());
        let mut keys = Vec::with_capacity(rows.len());
        for row in rows {
            let key = checked_key(&self.candidate, collection, row)?;
            if seen.insert(key.clone()) {
                keys.push(key);
            }
        }
        let mut flushed = load_flushed_rows(storage, &self.candidate, collection, &keys).await?;
        let mut images = HashMap::with_capacity(keys.len());
        for key in &keys {
            if let Some(row) = stored_row(&self.candidate, collection, key, &mut flushed)? {
                images.insert(storage_id_for_encoded_key(key), row);
            }
        }
        Ok(images)
    }

    /// Replace the current row of each key in `rows` with its new values,
    /// stamped at `stamp`. The old version ends there and stays as history.
    ///
    /// A key is the one primary-key value of the row, or a `Value::Array` of
    /// every component of a composite key in schema order. Returns, in `rows`
    /// order, the stored values of each replaced row. A key with no current
    /// row replaces nothing and returns `None`.
    ///
    /// Each replaced row records its write effect. A row whose values
    /// name another key first records the end of its old key.
    ///
    /// Fails with `BadRequest` on a timeseries collection, which is
    /// append-only. Fails with `BadRequest` when a composite key is not an
    /// array of one value per key column.
    pub(crate) fn update_rows(
        &mut self,
        collection: &str,
        rows: Vec<(Value, Vec<Value>)>,
        stamp: i64,
    ) -> Result<Vec<Option<Vec<Value>>>, LiteError> {
        self.check_mutable(collection, "UPDATE")?;
        let mut written = Vec::with_capacity(rows.len());
        for (key, mut values) in rows {
            let state = &mut self.candidate;
            super::reserved_cells::stamp_audit_cells(
                state.mutation.schema(),
                state.bitemporal,
                collection,
                &mut values,
                stamp,
            )?;
            match state.mutation.update(&key, &values, None, stamp) {
                Ok(_) => {
                    state.memtable_changed();
                    self.record_update(collection, key, &values, stamp)?;
                    written.push(Some(values));
                }
                Err(nodedb_columnar::ColumnarError::PrimaryKeyNotFound) => written.push(None),
                Err(error) => return Err(columnar_err_to_lite(error)),
            }
        }
        Ok(written)
    }

    /// Record the effects of the update of `key` to `values` at `stamp`: the
    /// end of `key` when the values name another key, then the write.
    fn record_update(
        &mut self,
        collection: &str,
        key: Value,
        values: &[Value],
        stamp: i64,
    ) -> Result<(), LiteError> {
        let schema = self.candidate.mutation.schema();
        let key_columns = schema.columns.iter().filter(|c| c.primary_key).count();
        // A one-column key is its value, even when that value is an array.
        let components = match &key {
            Value::Array(parts) if key_columns > 1 => parts.as_slice(),
            value => std::slice::from_ref(value),
        };
        let old = encoded_key_of_components(schema, collection, components)?;
        if old != checked_key(&self.candidate, collection, values)? {
            self.effects.push(ColumnarRowEffect {
                ordinal: stamp,
                encoded_key: old,
                #[cfg(not(target_arch = "wasm32"))]
                pk: key,
                values: None,
            });
        }
        self.record_written(collection, values)
    }

    /// Read this private candidate while retaining its collection lease.
    pub(crate) async fn current_rows<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let keys: Vec<Vec<u8>> = self
            .candidate
            .mutation
            .pk_index()
            .iter()
            .map(|(key, _)| key.to_vec())
            .collect();
        let mut flushed = load_flushed_rows(storage, &self.candidate, collection, &keys).await?;
        keys.iter()
            .map(|key| {
                stored_row(&self.candidate, collection, key, &mut flushed)?.ok_or_else(|| {
                    LiteError::Storage {
                        detail: format!(
                            "columnar candidate for '{collection}' lost a selected row"
                        ),
                    }
                })
            })
            .collect()
    }

    /// Replace a selected row while preserving every primary-key component.
    pub(crate) fn replace_row(
        &mut self,
        collection: &str,
        prior: &[Value],
        values: Vec<Value>,
        stamp: i64,
    ) -> Result<Vec<Value>, LiteError> {
        let key = checked_key(&self.candidate, collection, prior)?;
        if !self.candidate.mutation.pk_index().contains(&key) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "columnar candidate for '{collection}' no longer binds its selected row"
                ),
            });
        }
        let values =
            super::upsert_batch::commit_row(&mut self.candidate, collection, &key, values, stamp)?;
        self.record_written(collection, &values)?;
        Ok(values)
    }

    /// Replace the selected current row `prior` with `values` at `stamp`,
    /// recording each row effect. The old version ends at `stamp` and stays
    /// as history.
    ///
    /// Values that name another one-column key move the row there: its old
    /// key ends at `stamp`, and a row the new key bound ends with it. A
    /// composite key stays in place.
    ///
    /// Fails with `BadRequest` on a timeseries collection, which is
    /// append-only, or when no current row binds `prior`. Fails with
    /// `Unsupported` when the values change a composite key.
    pub(crate) fn update_row(
        &mut self,
        collection: &str,
        prior: &[Value],
        values: Vec<Value>,
        stamp: i64,
    ) -> Result<Vec<Value>, LiteError> {
        self.check_mutable(collection, "UPDATE")?;
        let old_key = checked_key(&self.candidate, collection, prior)?;
        let moves = checked_key(&self.candidate, collection, &values)? != old_key;
        let single = {
            let mut components = self
                .candidate
                .mutation
                .schema()
                .columns
                .iter()
                .zip(prior)
                .filter(|(column, _)| column.primary_key)
                .map(|(_, value)| value);
            match (components.next(), components.next()) {
                (Some(key), None) => Some(key.clone()),
                _ => None,
            }
        };
        let Some(key) = single else {
            if moves {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "UPDATE on columnar collection '{collection}' changes a composite \
                         primary key. Delete the row and insert it under the new key"
                    ),
                });
            }
            return self.replace_row(collection, prior, values, stamp);
        };
        // The update records the end of a moved key and the write.
        self.update_rows(collection, vec![(key, values)], stamp)?
            .pop()
            .flatten()
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!(
                    "columnar candidate for '{collection}' does not bind its selected row"
                ),
            })
    }

    /// Refuse `statement` on a timeseries collection, which is append-only,
    /// with `BadRequest`.
    pub(crate) fn check_mutable(&self, collection: &str, statement: &str) -> Result<(), LiteError> {
        if matches!(self.candidate.profile, ColumnarProfile::Timeseries { .. }) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "{statement} not allowed on timeseries collection '{collection}' (append-only)"
                ),
            });
        }
        Ok(())
    }

    /// End a selected complete key without losing its history.
    pub(crate) fn delete_row(
        &mut self,
        collection: &str,
        row: &[Value],
        stamp: i64,
    ) -> Result<(), LiteError> {
        let key = checked_key(&self.candidate, collection, row)?;
        let location = self
            .candidate
            .mutation
            .pk_index()
            .get(&key)
            .copied()
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!(
                    "columnar candidate for '{collection}' no longer binds its selected row"
                ),
            })?;
        self.candidate
            .mutation
            .delete_row(row, stamp)
            .map_err(columnar_err_to_lite)?;
        let ordinal =
            self.candidate
                .mutation
                .sys_to_at(location)
                .ok_or_else(|| LiteError::Storage {
                    detail: format!(
                        "columnar candidate for '{collection}' did not stamp its deleted row"
                    ),
                })?;
        self.effects
            .push(row_effect(&self.candidate, row, ordinal, true)?);
        self.candidate.dirty = true;
        Ok(())
    }
}

pub(super) fn row_effect(
    state: &super::state::CollectionState,
    row: &[Value],
    ordinal: i64,
    deleted: bool,
) -> Result<ColumnarRowEffect, LiteError> {
    Ok(ColumnarRowEffect {
        ordinal,
        encoded_key: state
            .mutation
            .encode_pk_from_row(row)
            .map_err(columnar_err_to_lite)?,
        #[cfg(not(target_arch = "wasm32"))]
        pk: super::identity::key_of_row(&state.mutation.schema().columns, row),
        values: (!deleted).then(|| row.to_vec()),
    })
}
