// SPDX-License-Identifier: Apache-2.0
//! Prepare native document state and derived data before one owned durable commit.

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, TenantId};
use tokio::sync::OwnedRwLockReadGuard;

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::{CrdtUnitWrite, PreparedCrdtUnit};
use crate::engine::document::history::ops::is_bitemporal;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::query::document_ops::source_commit::{SourceCommitFinalizer, expose_at_empty_commit};
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::remote_intervals::{RowIntervals, VersionIntervals};

mod block;
mod native;
mod prepare;
mod purge;

pub(crate) use block::HistoryCheckpoint;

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

/// The CRDT-scoped memory every candidate of a write reserves from.
fn crdt_memory<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> ScopedMemory {
    ScopedMemory::new(
        engine.governor.clone(),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Crdt,
    )
}

/// One statement or one transaction block owns one native candidate per
/// collection until its atomic publication.
pub(crate) struct HistoryWrite {
    build: Option<OwnedRwLockReadGuard<()>>,
    ddl: Option<OwnedRwLockReadGuard<()>>,
    /// The system-time ordinal every row and derived entry of the write stamps.
    ordinal: i64,
    /// Collections whose rows append history versions at `ordinal`.
    history: Vec<String>,
    /// Collections whose history flag this write resolved.
    joined: Vec<String>,
    /// Rows a vector merge staged. A deleted one among them stays deleted.
    attached: Vec<(String, String)>,
    /// Rows a document write staged. Such a row takes the write's interval.
    written: Vec<(String, String)>,
    units: Vec<PreparedCrdtUnit>,
    memory: ScopedMemory,
    /// A clone of the admission the write runs under. The write owns it, so
    /// a transaction block can keep the write across statements.
    permit: TextMutationPermit,
    /// A remote change is authoritative: Origin already judged its constraints.
    /// It versions only rows whose postimage differs from the live row, and
    /// its index entries follow the merged rows with no unique refusal.
    authoritative: bool,
}

impl HistoryWrite {
    pub(crate) async fn begin<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
    ) -> Result<Self, LiteError> {
        Self::begin_many(engine, permit, &[collection]).await
    }

    /// One candidate that commits writes to every collection of `collections` together.
    ///
    /// The write draws one ordinal under `permit`. Every collection stamps it,
    /// and the versions of every history-keeping collection share it.
    ///
    /// A write under the admission of an open transaction block stages into
    /// the block's own candidate. A write path that reaches here under that
    /// admission would commit on its own, so it is refused with `25001`.
    pub(crate) async fn begin_many<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collections: &[&str],
    ) -> Result<Self, LiteError> {
        if engine.txn_blocks.block_for(permit).is_some() {
            return Err(crate::error::TxnError::NotInTransactionBlock {
                statement: format!(
                    "a write to '{}' that does not stage",
                    collections.join("', '")
                ),
            }
            .into());
        }
        engine.fts_state.commits.check_available()?;
        let mut history = Vec::new();
        for &collection in collections {
            if keeps_history(&*engine.storage, &engine.strict, collection).await? {
                history.push(collection.to_owned());
            }
        }
        let build = if history.is_empty() {
            None
        } else {
            Some(engine.indexes.bitemporal_build.clone().read_owned().await)
        };
        let ddl = engine.indexes.durable_ddl.clone().read_owned().await;
        Ok(Self {
            build,
            ddl: Some(ddl),
            ordinal: next_system_ordinal(permit.ordinal_admission()),
            history,
            joined: collections.iter().map(|&name| name.to_owned()).collect(),
            attached: Vec::new(),
            written: Vec::new(),
            units: Vec::new(),
            memory: crdt_memory(engine),
            permit: permit.clone(),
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

    /// Stage a document write of `rows`. Each row takes the interval the write records.
    pub(crate) fn apply_with_sync(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        sync: bool,
    ) -> Result<(), LiteError> {
        self.written.extend(
            rows.iter()
                .map(|&(id, _)| (collection.to_owned(), id.to_owned())),
        );
        self.stage(crdt, collection, rows, sync)
    }

    fn stage(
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

    /// Merge vector-owned fields into rows without reviving a deleted row.
    ///
    /// The merge always changes the CRDT copy. A row a delete left out of the
    /// indexes takes no history version and no index entry from it. Only a
    /// document write makes such a row live again.
    ///
    /// A merged row keeps its stored valid interval. A row with no version
    /// starts at all time. A row the statement also writes as a document
    /// takes the document write's interval.
    pub(crate) fn attach(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        sync: bool,
    ) -> Result<(), LiteError> {
        self.attached.extend(
            rows.iter()
                .map(|&(id, _)| (collection.to_owned(), id.to_owned())),
        );
        self.stage(crdt, collection, rows, sync)
    }

    /// `id` of `collection` took only vector merges in this statement.
    fn merged_only(&self, collection: &str, id: &str) -> bool {
        let is = |rows: &[(String, String)]| {
            rows.iter()
                .any(|(staged, row)| staged == collection && row == id)
        };
        is(&self.attached) && !is(&self.written)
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

    /// The ordinal every collection of the write stamps.
    pub(crate) fn ordinal(&self) -> i64 {
        self.ordinal
    }

    /// The stamp of `collection`'s derived text. Only a history-keeping
    /// collection keeps the ended text, as its history keeps the versions.
    pub(crate) fn text_stamp_of(&self, collection: &str) -> TextStamp {
        TextStamp::new(self.ordinal, self.keeps_history_of(collection))
    }

    pub(crate) fn keeps_history_of(&self, collection: &str) -> bool {
        self.history.iter().any(|kept| kept == collection)
    }

    pub(crate) fn keeps_history(&self) -> bool {
        !self.history.is_empty()
    }

    pub(crate) async fn record<'i, S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        _doc_ids: impl IntoIterator<Item = &'i str>,
    ) -> Result<(), LiteError> {
        self.record_intervals(engine, collection, ALL_TIME).await
    }

    /// Record a write whose every live version is valid over
    /// `[valid_from_ms, valid_until_ms)`. A row only a vector merge staged
    /// keeps its stored interval.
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

    /// Record a remote change from Origin, a peer, or a rejected delta, or a
    /// local import. Each live row's version takes the interval `named`
    /// gives it. A row
    /// whose body stays as it is still takes a version when Origin moved its
    /// interval. `after` resolves with the change's batch, after every other
    /// publication. A change that writes nothing exposes `after` at an empty
    /// commit.
    pub(crate) async fn record_remote_then<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        named: &RowIntervals,
        after: Box<dyn SourceCommitFinalizer>,
    ) -> Result<(), LiteError> {
        self.record_intervals_then(engine, collection, VersionIntervals::PerRow(named), after)
            .await
    }

    /// Record a write as [`Self::record`] does. `after` resolves with the
    /// write's batch, after every other publication. A write that writes
    /// nothing exposes `after` at an empty commit.
    pub(crate) async fn record_then<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        after: Box<dyn SourceCommitFinalizer>,
    ) -> Result<(), LiteError> {
        self.record_intervals_then(engine, collection, ALL_TIME, after)
            .await
    }

    async fn record_intervals_then<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        intervals: VersionIntervals<'_>,
        after: Box<dyn SourceCommitFinalizer>,
    ) -> Result<(), LiteError> {
        match self
            .prepare_with_intervals(engine, collection, intervals)
            .await?
        {
            Some(mut source) => {
                source.chain_finalizer(after);
                source.execute().await
            }
            None => {
                let draws = std::sync::Arc::clone(self.permit.draws());
                expose_at_empty_commit(&*engine.storage, after, draws).await
            }
        }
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
}
