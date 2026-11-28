// SPDX-License-Identifier: Apache-2.0
//! Durable row mutations on private collection candidates.

use super::segments::columnar_err_to_lite;
use super::state::ColumnarEngine;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_types::columnar::ColumnarProfile;
use nodedb_types::value::Value;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Commit one inserted row and its outbound entry together, stamped at
    /// the caller's `stamp` with no admission. A fixture for tests that write
    /// a candidate directly.
    #[cfg(test)]
    pub(crate) async fn insert(
        &self,
        collection: &str,
        values: &[Value],
        stamp: i64,
    ) -> Result<(), LiteError> {
        self.insert_admitted(collection, values, stamp, None).await
    }

    /// Commit one inserted row stamped at `stamp`, under `permit` when one is
    /// given. The caller draws `stamp` under that admission.
    pub(crate) async fn insert_admitted(
        &self,
        collection: &str,
        values: &[Value],
        stamp: i64,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        self.insert_durable_batch_admitted(
            collection,
            vec![values.to_vec()],
            false,
            false,
            SystemStamp::At(stamp),
            permit,
        )
        .await
        .map(|_| ())
    }

    /// End the current row while retaining its history, stamped at the
    /// caller's `stamp` with no admission. A fixture for tests that write a
    /// candidate directly.
    #[cfg(test)]
    pub(crate) async fn delete(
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

    /// [`Self::delete_durable_batch_admitted`] with no admission, for tests
    /// that write a candidate directly.
    #[cfg(test)]
    pub(crate) async fn delete_durable_batch(
        &self,
        collection: &str,
        keys: Vec<Value>,
        stamp: i64,
    ) -> Result<Vec<Value>, LiteError> {
        self.delete_durable_batch_admitted(collection, keys, stamp, None)
            .await
    }

    /// End the current row of each key in `keys` at `stamp`, under `permit`
    /// when one is given. The caller draws `stamp` under that admission.
    /// Derived index entries stay. A user collection deletes through
    /// `columnar_ops::writes::delete_rows`, which removes them.
    pub(crate) async fn delete_durable_batch_admitted(
        &self,
        collection: &str,
        keys: Vec<Value>,
        stamp: i64,
        permit: Option<&TextMutationPermit>,
    ) -> Result<Vec<Value>, LiteError> {
        let mut prepared = self.prepare_mutation_admitted(collection, permit).await?;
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

    /// Replace the current row while retaining its history, stamped at the
    /// caller's `stamp` with no admission. A fixture for tests that write a
    /// candidate directly.
    #[cfg(test)]
    pub(crate) async fn update(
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

    /// [`Self::update_durable_batch_admitted`] with no admission, for tests
    /// that write a candidate directly.
    #[cfg(test)]
    pub(crate) async fn update_durable_batch(
        &self,
        collection: &str,
        rows: Vec<(Value, Vec<Value>)>,
        stamp: i64,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        self.update_durable_batch_admitted(collection, rows, stamp, None)
            .await
    }

    /// Replace the current row of each key in `rows` at `stamp`, under
    /// `permit` when one is given. The caller draws `stamp` under that
    /// admission.
    pub(crate) async fn update_durable_batch_admitted(
        &self,
        collection: &str,
        rows: Vec<(Value, Vec<Value>)>,
        stamp: i64,
        permit: Option<&TextMutationPermit>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let mut prepared = self.prepare_mutation_admitted(collection, permit).await?;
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
