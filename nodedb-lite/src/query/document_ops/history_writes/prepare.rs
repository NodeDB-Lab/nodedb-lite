// SPDX-License-Identifier: Apache-2.0
//! Turn staged native candidates into owned durable commits.

use crate::engine::document::history::ops::write::version_write_ops;
use crate::error::LiteError;
use crate::index::document::row_value;
use crate::nodedb::LockExt;
use crate::nodedb::convert::{document_to_msgpack, loro_value_to_document};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::remote_intervals::{RowIntervals, VersionIntervals, row_versions};
use super::super::source_commit::OwnedSourceCommit;
use super::{ALL_TIME, HistoryWrite};
use crate::engine::document::history::ops::read::versioned_get_current;

impl HistoryWrite {
    /// Prepare native rows and derived candidates without starting storage I/O.
    pub(crate) async fn prepare<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        self.prepare_with_intervals_and_removals(
            engine,
            collection,
            ALL_TIME,
            #[cfg(feature = "fts")]
            &[],
        )
        .await
    }

    /// [`Self::prepare`] with additional collection text removals
    /// (such as retired strict storage identities during conversion).
    #[cfg(feature = "fts")]
    pub(crate) async fn prepare_with_text_removals<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        extra_text_removals: &[(&str, crate::engine::fts::manager::TextStamp)],
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        self.prepare_with_intervals_and_removals(engine, collection, ALL_TIME, extra_text_removals)
            .await
    }

    /// Prepare the staged writes of every collection of `collections` into one owned commit.
    /// A row a document write staged is valid for all time. A row only a
    /// vector merge staged keeps its stored interval.
    pub(crate) async fn prepare_many<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collections: &[&str],
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        let mut merged: Option<OwnedSourceCommit<S>> = None;
        for collection in collections {
            let Some(source) = self
                .prepare_with_intervals(engine, collection, ALL_TIME)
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

    /// `id` took a vector merge, and a delete left it out of the indexes.
    fn attached_to_deleted<S: StorageEngine>(
        &self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        id: &str,
    ) -> bool {
        self.merged_only(collection, id) && engine.indexes.is_tombstoned(collection, id)
    }

    /// Prepare and execute a native write for `collection` at `[i64::MIN, i64::MAX)`,
    /// bundling any newly inferred schemaless fields into the same commit.
    pub(crate) async fn record_with_inferred<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        inferred: Vec<String>,
    ) -> Result<(), LiteError> {
        self.record_intervals_with_inferred(engine, collection, ALL_TIME, inferred)
            .await
    }

    /// Prepare and execute a native write over `[valid_from_ms, valid_until_ms)`,
    /// bundling any newly inferred schemaless fields into the same commit.
    pub(crate) async fn record_with_valid_time_and_inferred<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        valid_from_ms: i64,
        valid_until_ms: i64,
        inferred: Vec<String>,
    ) -> Result<(), LiteError> {
        let intervals = VersionIntervals::Uniform {
            from_ms: valid_from_ms,
            until_ms: valid_until_ms,
        };
        self.record_intervals_with_inferred(engine, collection, intervals, inferred)
            .await
    }

    /// Prepare and execute a native write with per-row intervals, bundling any
    /// newly inferred schemaless fields into the same commit.
    pub(crate) async fn record_rows_with_inferred<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        resolved: &RowIntervals,
        inferred: Vec<String>,
    ) -> Result<(), LiteError> {
        self.record_intervals_with_inferred(
            engine,
            collection,
            VersionIntervals::PerRow(resolved),
            inferred,
        )
        .await
    }

    async fn record_intervals_with_inferred<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        intervals: VersionIntervals<'_>,
        inferred: Vec<String>,
    ) -> Result<(), LiteError> {
        match self
            .prepare_with_intervals(engine, collection, intervals)
            .await?
        {
            Some(mut source) => {
                crate::query::document_ops::field_rules::attach_inferred_meta(
                    engine,
                    &mut source,
                    &[(collection, inferred)],
                )
                .await?;
                source.execute().await
            }
            None if inferred.is_empty() => Ok(()),
            None => Err(LiteError::Corrupted {
                detail: format!(
                    "inferred schema update for '{collection}' lost its native candidate"
                ),
            }),
        }
    }

    pub(super) async fn prepare_with_intervals<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        intervals: VersionIntervals<'_>,
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        self.prepare_with_intervals_and_removals(
            engine,
            collection,
            intervals,
            #[cfg(feature = "fts")]
            &[],
        )
        .await
    }

    async fn prepare_with_intervals_and_removals<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        intervals: VersionIntervals<'_>,
        #[cfg(feature = "fts")] extra_text_removals: &[(
            &str,
            crate::engine::fts::manager::TextStamp,
        )],
    ) -> Result<Option<OwnedSourceCommit<S>>, LiteError> {
        let Some(position) = self
            .units
            .iter()
            .position(|unit| unit.collection() == collection)
        else {
            return Ok(None);
        };
        let mut unit = self.units.remove(position);
        let keeps_history = self.keeps_history_of(collection);
        let ordinal = self.ordinal;
        #[cfg(feature = "fts")]
        let stamp = self.text_stamp_of(collection);
        if keeps_history {
            unit.name_history_ordinal(ordinal);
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
            if keeps_history {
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
        // A vector merge onto a deleted row leaves it deleted.
        ids.retain(|id| !self.attached_to_deleted(engine, collection, id));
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
        let versions = if keeps_history {
            // An authoritative change takes the intervals Origin names.
            let merged: Vec<bool> = ids
                .iter()
                .map(|id| !self.authoritative && self.merged_only(collection, id))
                .collect();
            let kept =
                merged_intervals(engine, collection, &ids, &bodies, &merged, intervals).await?;
            let intervals = kept.as_ref().map_or(intervals, VersionIntervals::PerRow);
            row_versions(&*engine.storage, collection, &ids, &bodies, intervals).await?
        } else {
            Vec::new()
        };
        let writes = version_write_ops(collection, ordinal, &versions)?;
        #[cfg(feature = "fts")]
        let derived = if self.authoritative {
            crate::query::text_index::prepare_authoritative_derived_publication(
                engine,
                collection,
                &rows,
                stamp,
                sync_enabled,
            )
            .await?
        } else {
            crate::query::text_index::prepare_derived_with_removals(
                engine,
                collection,
                &rows,
                stamp,
                sync_enabled,
                |id| {
                    engine
                        .crdt
                        .lock_or_recover()
                        .read_document(collection, id)
                        .map(|row| row_value(&row))
                        .transpose()
                },
                extra_text_removals,
            )
            .await?
        };
        #[cfg(not(feature = "fts"))]
        let derived = {
            let _ = sync_enabled;
            crate::query::text_index::prepare_derived_no_fts(
                engine,
                collection,
                &rows,
                keeps_history,
                ordinal,
                self.authoritative,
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

/// The interval of every live row of `ids` when some live row took only
/// vector merges (`merged` per row). Such a row keeps its stored interval.
/// Every other row takes its interval from `intervals`. `None` when no live
/// row is merged only.
async fn merged_intervals<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    ids: &[String],
    bodies: &[Option<Vec<u8>>],
    merged: &[bool],
    intervals: VersionIntervals<'_>,
) -> Result<Option<RowIntervals>, LiteError> {
    let live = || {
        ids.iter()
            .zip(bodies)
            .zip(merged)
            .filter(|((_, body), _)| body.is_some())
            .map(|((id, _), &merged)| (id, merged))
    };
    if !live().any(|(_, merged)| merged) {
        return Ok(None);
    }
    let mut resolved = RowIntervals::with_capacity(ids.len());
    for (id, merged) in live() {
        let interval = if merged {
            versioned_get_current(&*engine.storage, collection, id)
                .await?
                .map_or((i64::MIN, i64::MAX), |version| {
                    (version.valid_from_ms, version.valid_until_ms)
                })
        } else {
            intervals.live(collection, id)?
        };
        resolved.insert(id.clone(), interval);
    }
    Ok(Some(resolved))
}
