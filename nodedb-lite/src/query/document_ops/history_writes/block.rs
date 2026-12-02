// SPDX-License-Identifier: Apache-2.0
//! One native history write across every statement of a transaction block.

use std::collections::{BTreeMap, HashMap};

use loro::LoroValue;

use crate::engine::crdt::engine::PreparedCrdtUnit;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::super::remote_intervals::{RowIntervals, VersionIntervals};
use super::super::source_commit::OwnedSourceCommit;
use super::{HistoryWrite, crdt_memory, keeps_history};

/// A savepoint copy of the candidates of a block's history write.
pub(crate) struct HistoryCheckpoint {
    units: Vec<PreparedCrdtUnit>,
    attached: Vec<(String, String)>,
    written: Vec<(String, String)>,
}

impl HistoryWrite {
    /// A write that collects the statements of one transaction block.
    ///
    /// It draws the block's ordinal under `permit`. Every statement stamps it.
    ///
    /// It holds the bitemporal build guard and the DDL guard until COMMIT,
    /// ROLLBACK or Drop. Both are taken in the order every write takes them,
    /// so a collection that joins later never takes a guard out of order.
    pub(crate) async fn begin_block<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
    ) -> Result<Self, LiteError> {
        engine.fts_state.commits.check_available()?;
        let build = engine.indexes.bitemporal_build.clone().read_owned().await;
        let ddl = engine.indexes.durable_ddl.clone().read_owned().await;
        Ok(Self {
            build: Some(build),
            ddl: Some(ddl),
            ordinal: next_system_ordinal(permit.ordinal_admission()),
            history: Vec::new(),
            joined: Vec::new(),
            attached: Vec::new(),
            written: Vec::new(),
            units: Vec::new(),
            memory: crdt_memory(engine),
            permit: permit.clone(),
            authoritative: false,
        })
    }

    /// Resolve the history flag of `collection` before its first staged row.
    ///
    /// Every history-keeping collection versions at the write's ordinal.
    pub(crate) async fn join<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
    ) -> Result<(), LiteError> {
        if self.joined.iter().any(|joined| joined == collection) {
            return Ok(());
        }
        if keeps_history(&*engine.storage, &engine.strict, collection).await? {
            if self.build.is_none() {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "history-keeping collection '{collection}' joins a write that holds no \
                         bitemporal build guard. Begin the write with the collection"
                    ),
                });
            }
            self.history.push(collection.to_owned());
        }
        self.joined.push(collection.to_owned());
        Ok(())
    }

    /// The proof of the admission the write runs under, for a system-time
    /// draw of its statements.
    pub(crate) fn ordinal_admission(&self) -> OrdinalAdmission<'_> {
        self.permit.ordinal_admission()
    }

    /// The candidate image of row `id` of `collection`. `None` when no
    /// staged write touched the row. `Some(None)` when one deleted it.
    pub(crate) fn touched_document(&self, collection: &str, id: &str) -> Option<Option<LoroValue>> {
        self.units
            .iter()
            .find(|unit| unit.collection() == collection)
            .and_then(|unit| unit.touched(id))
            .map(|row| row.cloned())
    }

    /// Whether a write staged after touch mark `mark` touched row `id` of
    /// `collection`.
    pub(crate) fn touched_after(&self, collection: &str, id: &str, mark: u64) -> bool {
        self.units
            .iter()
            .find(|unit| unit.collection() == collection)
            .is_some_and(|unit| unit.touched_after(id, mark))
    }

    /// Every row of `collection` a staged write touched, with its candidate
    /// image. `None` when the write staged nothing in `collection`.
    pub(crate) fn candidate_rows(
        &self,
        collection: &str,
    ) -> Option<BTreeMap<String, Option<LoroValue>>> {
        self.units
            .iter()
            .find(|unit| unit.collection() == collection)
            .map(|unit| {
                unit.touched_rows()
                    .map(|(id, row)| (id.to_owned(), row.cloned()))
                    .collect()
            })
    }

    /// A private copy of every staged candidate, for a savepoint.
    pub(crate) fn checkpoint(&self) -> Result<HistoryCheckpoint, LiteError> {
        Ok(HistoryCheckpoint {
            units: self
                .units
                .iter()
                .map(PreparedCrdtUnit::fork)
                .collect::<Result<_, _>>()?,
            attached: self.attached.clone(),
            written: self.written.clone(),
        })
    }

    /// Replace every staged candidate with a copy of `checkpoint`.
    ///
    /// A candidate staged after the checkpoint drops, and its collection
    /// lease releases. The checkpoint stays usable for a later restore.
    pub(crate) fn restore(&mut self, checkpoint: &HistoryCheckpoint) -> Result<(), LiteError> {
        let units = checkpoint
            .units
            .iter()
            .map(PreparedCrdtUnit::fork)
            .collect::<Result<_, _>>()?;
        self.units = units;
        self.attached = checkpoint.attached.clone();
        self.written = checkpoint.written.clone();
        Ok(())
    }

    /// Prepare every staged candidate of the block into one owned commit.
    ///
    /// Each collection's derived text and sparse changes come from its final
    /// candidate rows against the live rows. Each live row's version takes
    /// the interval `intervals` resolved for it.
    pub(crate) async fn prepare_block<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        intervals: &HashMap<String, RowIntervals>,
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        let collections: Vec<String> = self
            .units
            .iter()
            .map(|unit| unit.collection().to_owned())
            .collect();
        let unnamed = RowIntervals::new();
        let mut merged: Option<OwnedSourceCommit<S>> = None;
        for collection in &collections {
            let rows = intervals.get(collection).unwrap_or(&unnamed);
            let Some(source) = self
                .prepare_with_intervals(engine, collection, VersionIntervals::PerRow(rows))
                .await?
            else {
                continue;
            };
            merged = Some(match merged.take() {
                Some(mut commit) => {
                    commit.absorb(source)?;
                    commit
                }
                None => source,
            });
        }
        Ok(merged)
    }
}
