// SPDX-License-Identifier: Apache-2.0
//! Prepare native document state and derived data before one owned durable commit.

use nodedb_fts::UNVERSIONED;
use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};
use tokio::sync::OwnedRwLockReadGuard;

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::{CrdtUnitWrite, PreparedCrdtUnit};
use crate::engine::document::history::ops::is_bitemporal;
use crate::engine::document::history::ops::write::version_write_ops;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::index::document::row_value;
use crate::nodedb::LockExt;
use crate::nodedb::convert::{document_to_msgpack, loro_value_to_document};
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::remote_intervals::{RowIntervals, VersionIntervals, row_versions};
use super::source_commit::OwnedSourceCommit;

/// Every version valid for all time.
const ALL_TIME: VersionIntervals<'static> = VersionIntervals::Uniform {
    from_ms: i64::MIN,
    until_ms: i64::MAX,
};

/// Whether a write to `collection` appends native history versions.
///
/// A schemaless collection flagged bitemporal keeps them. A strict collection keeps its own.
pub(crate) async fn keeps_history<S: StorageEngine>(
    storage: &S,
    strict: &StrictEngine<S>,
    collection: &str,
) -> Result<bool, LiteError> {
    Ok(strict.schema(collection).is_none() && is_bitemporal(storage, collection).await?)
}

/// One collection statement owns one native candidate until its atomic publication.
pub(crate) struct HistoryWrite<'e> {
    build: Option<OwnedRwLockReadGuard<()>>,
    ddl: Option<OwnedRwLockReadGuard<()>>,
    ordinal: i64,
    units: Vec<PreparedCrdtUnit>,
    memory: ScopedMemory,
    permit: &'e TextMutationPermit,
    /// A remote change is authoritative: Origin already judged its constraints.
    /// It versions only rows whose postimage differs from the live row, and
    /// its index entries follow the merged rows with no unique refusal.
    authoritative: bool,
}

impl<'e> HistoryWrite<'e> {
    pub(crate) async fn begin<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &'e TextMutationPermit,
        collection: &str,
    ) -> Result<Self, LiteError> {
        engine.fts_state.commits.check_available()?;
        let keeps_history = keeps_history(&*engine.storage, &engine.strict, collection).await?;
        let build = if keeps_history {
            Some(engine.indexes.bitemporal_build.clone().read_owned().await)
        } else {
            None
        };
        let ddl = engine.indexes.durable_ddl.clone().read_owned().await;
        Ok(Self {
            build,
            ddl: Some(ddl),
            ordinal: if keeps_history {
                next_system_ordinal()
            } else {
                UNVERSIONED
            },
            units: Vec::new(),
            memory: ScopedMemory::new(
                engine.governor.clone(),
                DatabaseId::DEFAULT,
                TenantId::new(0),
                EngineId::Crdt,
            ),
            permit,
            authoritative: false,
        })
    }

    /// Stage a remote Loro update of `collection` in a fresh candidate.
    ///
    /// Nothing is queued for Origin. Returns the ids of the rows the update wrote.
    pub(crate) fn import_remote(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        data: &[u8],
    ) -> Result<Vec<String>, LiteError> {
        if self
            .units
            .iter()
            .any(|unit| unit.collection() == collection)
        {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "a remote import into '{collection}' needs a fresh candidate. Record the staged write first"
                ),
            });
        }
        let unit = crdt.prepare_remote_import(collection, data, self.memory.clone())?;
        let changed = unit.changed_ids().map(str::to_owned).collect();
        self.units.push(unit);
        self.authoritative = true;
        Ok(changed)
    }

    /// Stage the rollback of pending delta `mutation_id` of `collection` in a
    /// fresh candidate. The row returns to its state before the delta.
    ///
    /// The rollback is authoritative, because Origin's refusal decided it.
    /// Returns `false` when no pending delta has the id.
    pub(crate) fn reject_local(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        mutation_id: u64,
    ) -> Result<bool, LiteError> {
        if self
            .units
            .iter()
            .any(|unit| unit.collection() == collection)
        {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "a rejected delta rollback in '{collection}' needs a fresh candidate. Record the staged write first"
                ),
            });
        }
        let Some(unit) = crdt.prepare_reject_rollback(mutation_id, self.memory.clone())? else {
            return Ok(false);
        };
        if unit.collection() != collection {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "rejected delta {mutation_id} belongs to '{}', not '{collection}'. Begin the rollback on its own collection",
                    unit.collection()
                ),
            });
        }
        self.units.push(unit);
        self.authoritative = true;
        Ok(true)
    }

    /// Stage a remote row post-image. Nothing is queued for Origin.
    pub(crate) fn apply_remote(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
    ) -> Result<(), LiteError> {
        self.authoritative = true;
        self.apply_with_sync(crdt, collection, rows, false)
    }

    /// Apply assignments to private native state, preserving authoritative container identities.
    pub(crate) fn apply(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
    ) -> Result<(), LiteError> {
        self.apply_with_sync(crdt, collection, rows, true)
    }

    pub(crate) fn apply_with_sync(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        sync: bool,
    ) -> Result<(), LiteError> {
        if let Some(unit) = self
            .units
            .iter_mut()
            .find(|unit| unit.collection() == collection)
        {
            crdt.extend_prepared_unit(unit, rows)
        } else {
            let unit = crdt.prepare_unit(collection, rows, sync, self.memory.clone())?;
            self.units.push(unit);
            Ok(())
        }
    }

    /// [`Self::apply_with_sync`] for a write that names the valid interval
    /// `interval`. Each outbound delta the write stages carries it, so Origin
    /// stores the interval this candidate records in history.
    ///
    /// A live row whose write staged no Loro operation gets an interval-only
    /// delta instead. Loro skips a value already set, so a write that only
    /// moves the interval reaches Origin this way.
    pub(crate) fn apply_with_valid_time(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        sync: bool,
        interval: nodedb_sql::types::ValidInterval,
    ) -> Result<(), LiteError> {
        let start = self
            .units
            .iter()
            .find(|unit| unit.collection() == collection)
            .map_or(0, PreparedCrdtUnit::pending_len);
        self.apply_with_sync(crdt, collection, rows, sync)?;
        if let Some(unit) = self
            .units
            .iter_mut()
            .find(|unit| unit.collection() == collection)
        {
            unit.name_valid_time_from(start, interval.from_ms, interval.until_ms);
            crdt.stage_interval_only(
                unit,
                start,
                rows.iter().map(|&(id, _)| id),
                interval.from_ms,
                interval.until_ms,
            )?;
        }
        Ok(())
    }

    /// [`Self::apply`] for one row write. Each outbound delta the write
    /// stages names `named` when it is `Some`.
    pub(crate) fn apply_naming(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        named: Option<nodedb_sql::types::ValidInterval>,
    ) -> Result<(), LiteError> {
        match named {
            Some(interval) => self.apply_with_valid_time(crdt, collection, rows, true, interval),
            None => self.apply(crdt, collection, rows),
        }
    }

    /// Read a touched row's candidate postimage before storage handoff.
    pub(crate) fn read_document(&self, collection: &str, id: &str) -> Option<loro::LoroValue> {
        self.units
            .iter()
            .find(|unit| unit.collection() == collection)
            .and_then(|unit| unit.read_deep(id))
            .cloned()
    }

    pub(crate) fn ordinal(&self) -> i64 {
        self.ordinal
    }

    /// Prepare native rows and derived candidates without starting storage I/O.
    pub(crate) async fn prepare<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        self.prepare_with_intervals(engine, collection, ALL_TIME)
            .await
    }

    pub(crate) fn keeps_history(&self) -> bool {
        self.ordinal != UNVERSIONED
    }

    pub(crate) async fn record<'i, S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        _doc_ids: impl IntoIterator<Item = &'i str>,
    ) -> Result<(), LiteError> {
        self.record_intervals(engine, collection, ALL_TIME).await
    }

    /// API callers retain their wall-clock valid-time contract.
    pub(crate) async fn record_with_valid_time<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        valid_from_ms: i64,
        valid_until_ms: i64,
    ) -> Result<(), LiteError> {
        let intervals = VersionIntervals::Uniform {
            from_ms: valid_from_ms,
            until_ms: valid_until_ms,
        };
        self.record_intervals(engine, collection, intervals).await
    }

    /// Record a local write. Each live row's version takes the interval
    /// `resolved` gives it. A collection without history records no version.
    pub(crate) async fn record_rows<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        resolved: &RowIntervals,
    ) -> Result<(), LiteError> {
        self.record_intervals(engine, collection, VersionIntervals::PerRow(resolved))
            .await
    }

    /// Record a remote change from Origin. Each live row's version takes the
    /// stored interval `named` gives it. A row whose body stays as it is
    /// still takes a version when Origin moved its interval.
    pub(crate) async fn record_remote<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        named: &RowIntervals,
    ) -> Result<(), LiteError> {
        self.record_intervals(engine, collection, VersionIntervals::PerRow(named))
            .await
    }

    async fn record_intervals<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        intervals: VersionIntervals<'_>,
    ) -> Result<(), LiteError> {
        if let Some(source) = self
            .prepare_with_intervals(engine, collection, intervals)
            .await?
        {
            source.execute().await?;
        }
        Ok(())
    }

    async fn prepare_with_intervals<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        intervals: VersionIntervals<'_>,
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        let Some(position) = self
            .units
            .iter()
            .position(|unit| unit.collection() == collection)
        else {
            return Ok(None);
        };
        let mut unit = self.units.remove(position);
        if self.keeps_history() {
            unit.name_history_ordinal(self.ordinal);
        }
        let sync_enabled = unit.sync_enabled();
        let mut ids: Vec<String> = unit.changed_ids().map(str::to_owned).collect();
        if self.authoritative {
            // The live row is the preimage until this candidate publishes.
            let unchanged: Vec<String> = {
                let crdt = engine.crdt.lock_or_recover();
                let (changed, unchanged): (Vec<String>, Vec<String>) =
                    ids.into_iter().partition(|id| {
                        crdt.read_document(collection, id).as_ref() != unit.read_deep(id)
                    });
                ids = changed;
                unchanged
            };
            if self.keeps_history() {
                // Only a row the change keeps live takes a moved interval.
                let unchanged_live: Vec<String> = unchanged
                    .into_iter()
                    .filter(|id| unit.read_deep(id).is_some())
                    .collect();
                let moved = intervals
                    .moved_intervals(&*engine.storage, collection, unchanged_live)
                    .await?;
                ids.extend(moved);
            }
        }
        let mut bodies = Vec::with_capacity(ids.len());
        let mut rows = Vec::with_capacity(ids.len());
        for id in &ids {
            let row = unit.read_deep(id);
            bodies.push(
                row.map(|row| document_to_msgpack(&loro_value_to_document(id, row)?))
                    .transpose()?,
            );
            rows.push((id.as_str(), row.map(row_value).transpose()?));
        }
        let versions = if self.keeps_history() {
            row_versions(&*engine.storage, collection, &ids, &bodies, intervals).await?
        } else {
            Vec::new()
        };
        let writes = version_write_ops(collection, self.ordinal, &versions)?;
        let derived = if self.authoritative {
            crate::query::text_index::prepare_authoritative_derived_publication(
                engine,
                collection,
                &rows,
                self.ordinal,
                sync_enabled,
            )
            .await?
        } else {
            crate::query::text_index::prepare_derived_publication(
                engine,
                collection,
                &rows,
                self.ordinal,
                sync_enabled,
                |id| {
                    engine
                        .crdt
                        .lock_or_recover()
                        .read_document(collection, id)
                        .map(|row| row_value(&row))
                        .transpose()
                },
            )
            .await?
        };
        let commit = engine
            .crdt
            .lock_or_recover()
            .plan_prepared_persistence(unit)?;
        let guards = self
            .build
            .take()
            .into_iter()
            .chain(self.ddl.take())
            .collect();
        Ok(Some(OwnedSourceCommit {
            publication: Some(()),
            retained_guards: Vec::new(),
            #[cfg(not(target_arch = "wasm32"))]
            native_queues: Vec::new(),
            storage: engine.storage.clone(),
            crdt: engine.crdt.clone(),
            fts: engine.fts_state.clone(),
            indexes: engine.indexes.clone(),
            sparse: engine.sparse_state.clone(),
            units: vec![commit],
            prerequisite_memory: None,
            derived: vec![derived],
            writes,
            permit: self.permit.clone(),
            guards,
            finalizer: None,
        }))
    }
}
