// SPDX-License-Identifier: Apache-2.0
//! Checked row selection and complete-key mutations on a retained candidate.

use nodedb_types::{Value, columnar::ColumnarSchema};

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
        values: (!deleted).then(|| row.to_vec()),
    })
}
