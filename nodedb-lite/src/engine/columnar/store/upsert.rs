// SPDX-License-Identifier: Apache-2.0
//! Complete-key UPSERT resolves assignments under the collection mutation lease.

use nodedb_types::Value;

#[cfg(test)]
use super::state::ColumnarEngine;
use super::upsert_batch::commit_row;
use super::upsert_lookup::{checked_key, load_flushed_rows, stored_row};
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

#[cfg(test)]
impl<S: StorageEngine> ColumnarEngine<S> {
    /// Resolve one post-image against a private candidate and commit it
    /// durably. Production writers compose `prepare_mutation`, the candidate
    /// upsert and `commit_prepared` themselves, so their index work lands
    /// under the same lease. Tests drive that same path through this helper.
    pub(crate) async fn upsert_with(
        &self,
        collection: &str,
        incoming: &[Value],
        system_from: SystemStamp<'_>,
        resolve: impl FnOnce(Option<&[Value]>) -> Result<Vec<Value>, LiteError>,
    ) -> Result<Vec<Value>, LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let values = prepared
            .upsert_with(
                self.storage.as_ref(),
                collection,
                incoming,
                system_from,
                resolve,
            )
            .await?;
        self.commit_prepared(collection, prepared, std::slice::from_ref(&values))
            .await?;
        Ok(values)
    }
}

impl super::prepared::PreparedColumnarMutation {
    pub(crate) async fn upsert_with<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        incoming: &[Value],
        system_from: SystemStamp<'_>,
        resolve: impl FnOnce(Option<&[Value]>) -> Result<Vec<Value>, LiteError>,
    ) -> Result<Vec<Value>, LiteError> {
        let key = checked_key(&self.candidate, collection, incoming)?;
        let mut flushed = load_flushed_rows(
            storage,
            &self.candidate,
            collection,
            std::slice::from_ref(&key),
        )
        .await?;
        let stored = stored_row(&self.candidate, collection, &key, &mut flushed)?;
        let values = resolve(stored.as_deref())?;
        let values = commit_row(
            &mut self.candidate,
            collection,
            &key,
            values,
            system_from.one(),
        )?;
        self.record_written(collection, &values)?;
        Ok(values)
    }
}

#[cfg(test)]
#[path = "upsert_tests.rs"]
mod tests;
