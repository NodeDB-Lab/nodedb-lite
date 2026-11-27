// SPDX-License-Identifier: Apache-2.0
//! Durable row mutations on private collection candidates.

use super::segments::columnar_err_to_lite;
use super::state::ColumnarEngine;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_types::columnar::ColumnarProfile;
use nodedb_types::value::Value;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Commit one inserted row and its outbound entry together.
    pub async fn insert(
        &self,
        collection: &str,
        values: &[Value],
        stamp: i64,
    ) -> Result<(), LiteError> {
        self.insert_durable_batch(
            collection,
            vec![values.to_vec()],
            false,
            false,
            SystemStamp::At(stamp),
        )
        .await
        .map(|_| ())
    }

    /// End the current row while retaining its history.
    pub async fn delete(
        &self,
        collection: &str,
        pk: &Value,
        stamp: i64,
    ) -> Result<bool, LiteError> {
        Ok(!self
            .delete_durable_batch(collection, vec![pk.clone()], stamp)
            .await?
            .is_empty())
    }

    pub(crate) async fn delete_durable_batch(
        &self,
        collection: &str,
        keys: Vec<Value>,
        stamp: i64,
    ) -> Result<Vec<Value>, LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let state = &mut prepared.candidate;
        if matches!(state.profile, ColumnarProfile::Timeseries { .. }) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "DELETE not allowed on timeseries collection '{collection}' (append-only)"
                ),
            });
        }
        let mut deleted = Vec::with_capacity(keys.len());
        for key in keys {
            match state.mutation.delete(&key, stamp) {
                Ok(_) => {
                    state.dirty = true;
                    deleted.push(key);
                }
                Err(nodedb_columnar::ColumnarError::PrimaryKeyNotFound) => {}
                Err(error) => return Err(columnar_err_to_lite(error)),
            }
        }
        self.commit_prepared(collection, prepared, &[]).await?;
        Ok(deleted)
    }

    /// Replace the current row while retaining its history.
    pub async fn update(
        &self,
        collection: &str,
        old_pk: &Value,
        new_values: &[Value],
        stamp: i64,
    ) -> Result<bool, LiteError> {
        Ok(!self
            .update_durable_batch(
                collection,
                vec![(old_pk.clone(), new_values.to_vec())],
                stamp,
            )
            .await?
            .is_empty())
    }

    pub(crate) async fn update_durable_batch(
        &self,
        collection: &str,
        rows: Vec<(Value, Vec<Value>)>,
        stamp: i64,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let state = &mut prepared.candidate;
        if matches!(state.profile, ColumnarProfile::Timeseries { .. }) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "UPDATE not allowed on timeseries collection '{collection}' (append-only)"
                ),
            });
        }
        let mut written = Vec::with_capacity(rows.len());
        for (key, mut values) in rows {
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
                    written.push(values);
                }
                Err(nodedb_columnar::ColumnarError::PrimaryKeyNotFound) => {}
                Err(error) => return Err(columnar_err_to_lite(error)),
            }
        }
        self.commit_prepared(collection, prepared, &[]).await?;
        Ok(written)
    }
}
