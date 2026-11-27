// SPDX-License-Identifier: Apache-2.0
//! One candidate and one durable publication for mixed UPSERT rows.

use nodedb_types::Value;

use super::segments::columnar_err_to_lite;
use super::state::CollectionState;
#[cfg(test)]
use super::state::ColumnarEngine;
use super::upsert_lookup::{checked_key, load_flushed_rows, stored_row};
use crate::engine::fts::ordinal_admission::{OrdinalAdmission, SystemStamp};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

#[cfg(test)]
impl<S: StorageEngine> ColumnarEngine<S> {
    /// Resolve rows in input order and publish the complete batch once.
    ///
    /// Inputs already contain their declared defaults and generated values.
    /// The resolver returns final values without another materialization pass.
    /// Production writers call the candidate method under their own lease;
    /// tests drive that same path through this helper.
    pub(crate) async fn upsert_batch_with(
        &self,
        collection: &str,
        incoming: &[Vec<Value>],
        system_from: SystemStamp<'_>,
        resolve: impl FnMut(usize, &[Value], Option<&[Value]>) -> Result<Vec<Value>, LiteError> + Send,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        self.commits.check_available()?;
        if incoming.is_empty() {
            return Ok(Vec::new());
        }
        let mut prepared = self.prepare_mutation(collection).await?;
        let written = prepared
            .upsert_batch_with(
                self.storage.as_ref(),
                collection,
                incoming,
                system_from,
                resolve,
            )
            .await?;
        self.commit_prepared(collection, prepared, &written).await?;
        Ok(written)
    }
}

impl super::prepared::PreparedColumnarMutation {
    /// Resolve against this candidate, including rows accepted earlier in the batch.
    pub(crate) async fn upsert_batch_with<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        incoming: &[Vec<Value>],
        system_from: SystemStamp<'_>,
        mut resolve: impl FnMut(usize, &[Value], Option<&[Value]>) -> Result<Vec<Value>, LiteError>
        + Send,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        self.resolve_batch(
            storage,
            collection,
            incoming,
            system_from,
            |index, incoming, prior, _| resolve(index, incoming, prior),
        )
        .await
    }

    /// Materialize fresh incoming rows once before deriving keys and resolving conflicts.
    pub(crate) async fn upsert_fresh_batch_with<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        incoming: &[Vec<Value>],
        admission: OrdinalAdmission<'_>,
        mut materialize: impl FnMut(usize, &[Value], i64) -> Result<Vec<Value>, LiteError> + Send,
        mut resolve: impl FnMut(usize, &[Value], Option<&[Value]>, i64) -> Result<Vec<Value>, LiteError>
        + Send,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let stamps = self.reserve_fresh_stamps(admission, incoming.len())?;
        let Some(&first) = stamps.first() else {
            return Ok(Vec::new());
        };
        let materialized = incoming
            .iter()
            .zip(&stamps)
            .enumerate()
            .map(|(index, (row, &stamp))| {
                let mut values = materialize(index, row, stamp)?;
                stamp_system_cell(&self.candidate, collection, &mut values, stamp)?;
                Ok(values)
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        let system_index = self.candidate.mutation.schema().ts_system_idx();
        self.resolve_batch(
            storage,
            collection,
            &materialized,
            SystemStamp::At(first),
            |index, incoming, prior, stamp| {
                let mut values = resolve(index, incoming, prior, stamp)?;
                if let Some(index) = system_index {
                    let cell = values
                        .get_mut(index)
                        .ok_or_else(|| missing_system_cell(collection))?;
                    *cell = Value::Integer(stamp);
                }
                Ok(values)
            },
        )
        .await
    }

    /// Reserve one run above every live, ended, and flushed candidate version.
    /// The run is drawn under `admission`.
    pub(crate) fn reserve_fresh_stamps(
        &self,
        admission: OrdinalAdmission<'_>,
        count: usize,
    ) -> Result<Vec<i64>, LiteError> {
        if count == 0 {
            return Ok(Vec::new());
        }
        let requested = crate::runtime::reserve_system_ordinals(admission, count);
        let first = match self.candidate.mutation.newest_ordinal() {
            Some(newest) if newest >= requested => {
                newest
                    .checked_add(1)
                    .ok_or_else(|| LiteError::ProgramLimitExceeded {
                        detail: format!("columnar candidate cannot stamp above ordinal {newest}"),
                    })?
            }
            _ => requested,
        };
        row_stamp(first, count - 1)?;
        (0..count).map(|index| row_stamp(first, index)).collect()
    }

    async fn resolve_batch<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        incoming: &[Vec<Value>],
        system_from: SystemStamp<'_>,
        mut resolve: impl FnMut(usize, &[Value], Option<&[Value]>, i64) -> Result<Vec<Value>, LiteError>
        + Send,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        if incoming.is_empty() {
            return Ok(Vec::new());
        }
        let keys = incoming
            .iter()
            .map(|row| checked_key(&self.candidate, collection, row))
            .collect::<Result<Vec<_>, _>>()?;
        let first = system_from.first_of(incoming.len());
        // Check the final offset before any resolver runs or candidate changes.
        row_stamp(first, incoming.len() - 1)?;
        let mut flushed = load_flushed_rows(storage, &self.candidate, collection, &keys).await?;
        let mut written = Vec::with_capacity(incoming.len());
        for (index, (row, key)) in incoming.iter().zip(&keys).enumerate() {
            let prior = stored_row(&self.candidate, collection, key, &mut flushed)?;
            let base = row_stamp(first, index)?;
            let stamp = base;
            let values = resolve(index, row, prior.as_deref(), stamp)?;
            let values = commit_row(&mut self.candidate, collection, key, values, stamp)?;
            self.record_written(collection, &values)?;
            written.push(values);
        }
        Ok(written)
    }
}

fn stamp_system_cell(
    state: &CollectionState,
    collection: &str,
    values: &mut [Value],
    stamp: i64,
) -> Result<(), LiteError> {
    if let Some(index) = state.mutation.schema().ts_system_idx() {
        let cell = values
            .get_mut(index)
            .ok_or_else(|| missing_system_cell(collection))?;
        *cell = Value::Integer(stamp);
    }
    Ok(())
}

fn missing_system_cell(collection: &str) -> LiteError {
    LiteError::BadRequest {
        detail: format!("columnar UPSERT on '{collection}' omitted _ts_system"),
    }
}

pub(super) fn row_stamp(first: i64, index: usize) -> Result<i64, LiteError> {
    i64::try_from(index)
        .ok()
        .and_then(|offset| first.checked_add(offset))
        .ok_or_else(|| LiteError::ProgramLimitExceeded {
            detail: format!("columnar UPSERT ordinal {first} plus row offset {index} exceeds i64"),
        })
}

pub(super) fn commit_row(
    state: &mut CollectionState,
    collection: &str,
    key: &[u8],
    values: Vec<Value>,
    system_from: i64,
) -> Result<Vec<Value>, LiteError> {
    let mut values = values;
    super::reserved_cells::stamp_audit_cells(
        state.mutation.schema(),
        state.bitemporal,
        collection,
        &mut values,
        system_from,
    )?;
    if checked_key(state, collection, &values)? != key {
        return Err(LiteError::Unsupported {
            detail: "UPSERT cannot change the complete primary key".into(),
        });
    }
    state
        .mutation
        .insert(&values, system_from)
        .map_err(columnar_err_to_lite)?;
    state.memtable_changed();
    state
        .mutation
        .lookup_memtable_row_by_pk(key)
        .map_err(columnar_err_to_lite)?
        .ok_or_else(|| LiteError::Storage {
            detail: format!("columnar UPSERT on '{collection}' did not bind its written row"),
        })
}
