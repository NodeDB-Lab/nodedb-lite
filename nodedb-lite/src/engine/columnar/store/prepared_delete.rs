// SPDX-License-Identifier: Apache-2.0
//! Primary-key deletes on a retained candidate, with the image each delete ends.

use std::collections::HashSet;

use nodedb_types::Value;
use nodedb_types::columnar::ColumnarProfile;

use super::identity::encoded_key_of_components;
use super::prepared::PreparedColumnarMutation;
use super::prepared_rows::row_effect;
use super::segments::columnar_err_to_lite;
use super::upsert_lookup::{load_flushed_rows, stored_row};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

impl PreparedColumnarMutation {
    /// End the current row of each primary key in `keys` at `stamp`, keeping
    /// its history.
    ///
    /// A key is one primary-key value, or a `Value::Array` of every component
    /// of a composite key in schema order. A key with no current row ends
    /// nothing, and a repeated key ends its row once.
    ///
    /// Each ended row records its end effect, stamped `stamp`.
    ///
    /// Returns the image of every row that ended, in `keys` order. The images
    /// are read from this candidate under its collection lease, so they are
    /// the rows the commit ends. A derived index removes its entries from
    /// them.
    ///
    /// Fails with `BadRequest` on a timeseries collection, which is
    /// append-only.
    pub(crate) async fn delete_keys<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        keys: &[Value],
        stamp: i64,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        if matches!(self.candidate.profile, ColumnarProfile::Timeseries { .. }) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "DELETE not allowed on timeseries collection '{collection}' (append-only)"
                ),
            });
        }
        let mut seen = HashSet::with_capacity(keys.len());
        let mut encoded = Vec::with_capacity(keys.len());
        for key in keys {
            let components = match key {
                Value::Array(values) => values.as_slice(),
                value => std::slice::from_ref(value),
            };
            let bytes = encoded_key_of_components(
                self.candidate.mutation.schema(),
                collection,
                components,
            )?;
            if seen.insert(bytes.clone()) {
                encoded.push(bytes);
            }
        }
        let mut flushed = load_flushed_rows(storage, &self.candidate, collection, &encoded).await?;
        let mut ended = Vec::with_capacity(encoded.len());
        for key in &encoded {
            let Some(row) = stored_row(&self.candidate, collection, key, &mut flushed)? else {
                continue;
            };
            self.candidate
                .mutation
                .delete_row(&row, stamp)
                .map_err(columnar_err_to_lite)?;
            self.candidate.mark_dirty();
            self.effects
                .push(row_effect(&self.candidate, &row, stamp, true)?);
            ended.push(row);
        }
        Ok(ended)
    }
}
