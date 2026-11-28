// SPDX-License-Identifier: Apache-2.0
//! Stage list edits, version restores, local imports, collection clears and drops.
//! Commit local writes whose rows keep their valid intervals.

use std::sync::Arc;

use nodedb_physical::physical_plan::ValidTimeChange;
use nodedb_types::Value;

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::{CrdtListEdit, CrdtUnitWrite, PreparedCrdtUnit};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::clear::PreparedSparseReplacement;
use crate::error::LiteError;
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;

use super::HistoryWrite;

impl HistoryWrite {
    /// Stage `edit` of the movable list of row `document_id` of `collection`.
    ///
    /// The edit's outbound delta joins the candidate. Nothing changes the
    /// live document before the write records.
    pub(crate) fn edit_list(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        document_id: &str,
        edit: CrdtListEdit<'_>,
    ) -> Result<(), LiteError> {
        self.written
            .push((collection.to_owned(), document_id.to_owned()));
        let unit = self.unit_for(crdt, collection)?;
        crdt.stage_list_edit(unit, document_id, edit)
    }

    /// Stage the restore of row `document_id` of `collection` to its state
    /// at `version`.
    ///
    /// Returns the restore's outbound delta, as the candidate queues it.
    /// The delta is empty when the live row already matches.
    pub(crate) fn restore_to_version(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        document_id: &str,
        version: &loro::VersionVector,
    ) -> Result<Vec<u8>, LiteError> {
        self.written
            .push((collection.to_owned(), document_id.to_owned()));
        let unit = self.unit_for(crdt, collection)?;
        let start = unit.pending_len();
        crdt.stage_restore_to_version(unit, document_id, version)?;
        Ok(unit
            .pending_deltas()
            .get(start)
            .map(|delta| delta.delta_bytes.clone())
            .unwrap_or_default())
    }

    /// Stage update `data`, which this device wrote itself, of `collection`
    /// in a fresh candidate.
    ///
    /// The import is authoritative: it is this device's own state, so its
    /// index entries follow the merged rows with no unique refusal. Nothing
    /// is queued for Origin. Returns the ids of the rows the update wrote.
    pub(crate) fn import_local(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        data: &[u8],
    ) -> Result<Vec<String>, LiteError> {
        self.refuse_staged(collection, "a local import into")?;
        let unit = crdt.prepare_local_import(collection, data, self.memory.clone())?;
        let changed = unit.changed_ids().map(str::to_owned).collect();
        self.units.push(unit);
        self.authoritative = true;
        Ok(changed)
    }

    /// Stage the delete of every live row of `collection` in a fresh
    /// candidate. Each delete queues its own outbound delta.
    ///
    /// Returns the number of rows the clear deletes. A collection with no
    /// row stages nothing.
    pub(crate) fn stage_clear(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
    ) -> Result<usize, LiteError> {
        self.refuse_staged(collection, "a clear of")?;
        let ids = crdt.list_ids(collection);
        if ids.is_empty() {
            return Ok(0);
        }
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = ids
            .iter()
            .map(|id| (id.as_str(), CrdtUnitWrite::Delete))
            .collect();
        self.apply(crdt, collection, &rows)?;
        Ok(ids.len())
    }

    /// Delete every live row of `collection` in one durable commit, under
    /// `permit`. The same commit replaces every sparse entry of the
    /// collection, with its source rows and checkpoint blobs, with the
    /// entries `sparse_rows` derive. Each sparse row is `(id, fields)`. A drop
    /// passes none, and a conversion passes the rows under their new ids.
    /// The live document and sparse indexes change only after the commit.
    ///
    /// The commit holds no history version and no other derived change: the
    /// caller drops or moves the collection's indexes and text. Returns the
    /// number of rows deleted.
    pub(crate) async fn commit_clear<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
        sparse_rows: &[(&str, Option<Value>)],
    ) -> Result<usize, LiteError> {
        let mut sparse = PreparedSparseReplacement::prepare(
            &engine.sparse_state,
            engine.storage.as_ref(),
            collection,
            sparse_rows,
        )
        .await?;
        let mut history = Self::begin(engine, permit, collection).await?;
        let count = {
            let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            history.stage_clear(&mut crdt, collection)?
        };
        if count != 0 {
            let mut source = history.prepare_without_derived(engine, collection)?;
            source.writes.extend(sparse.take_writes());
            source.with_publication(sparse).execute().await?;
        } else if !sparse.is_empty() {
            engine.fts_state.commits.check_available()?;
            OwnedPreparedSource {
                storage: Arc::clone(&engine.storage),
                registry: Arc::clone(&engine.fts_state.commits),
                writes: sparse.take_writes(),
                publication: sparse,
                #[cfg(not(target_arch = "wasm32"))]
                queues: Vec::new(),
                guards: Vec::new(),
            }
            .execute_admitted(permit)
            .await?;
        }
        Ok(count)
    }

    /// Run the local write `stage` stages on `collection` in one durable
    /// commit, under `permit`. The live document changes only after the
    /// commit.
    ///
    /// Each row of `ids` keeps its current valid interval. Its history
    /// version and derived entries commit with the write. `stage` runs under
    /// the CRDT lock and stages the rows of `ids`. Returns the output of
    /// `stage`.
    pub(crate) async fn commit_keeping_intervals<S, T>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
        ids: &[&str],
        stage: impl FnOnce(&mut Self, &mut CrdtEngine) -> Result<T, LiteError>,
    ) -> Result<T, LiteError>
    where
        S: StorageEngine,
    {
        let mut history = Self::begin(engine, permit, collection).await?;
        let mut valid_times = RowValidTimes::new(collection, history.keeps_history());
        for id in ids {
            valid_times
                .resolve(&*engine.storage, id, ValidTimeChange::default())
                .await?;
        }
        let staged = {
            let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            stage(&mut history, &mut crdt)?
        };
        history
            .record_rows(engine, collection, valid_times.intervals())
            .await?;
        Ok(staged)
    }

    /// The candidate of `collection`, prepared on first use.
    fn unit_for(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
    ) -> Result<&mut PreparedCrdtUnit, LiteError> {
        let position = match self
            .units
            .iter()
            .position(|unit| unit.collection() == collection)
        {
            Some(position) => position,
            None => {
                let unit = crdt.prepare_unit(collection, &[], true, self.memory.clone())?;
                self.units.push(unit);
                self.units.len().saturating_sub(1)
            }
        };
        self.units.get_mut(position).ok_or(LiteError::Corrupted {
            detail: format!("the candidate of '{collection}' left its write before staging"),
        })
    }

    /// Refuse `what` when `collection` already holds a staged candidate.
    fn refuse_staged(&self, collection: &str, what: &str) -> Result<(), LiteError> {
        if self
            .units
            .iter()
            .any(|unit| unit.collection() == collection)
        {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "{what} '{collection}' needs a fresh candidate. Record the staged write first"
                ),
            });
        }
        Ok(())
    }
}
