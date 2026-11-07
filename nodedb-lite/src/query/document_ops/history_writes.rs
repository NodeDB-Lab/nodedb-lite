// SPDX-License-Identifier: Apache-2.0
//! SQL history writes retain CRDT undo until persistence succeeds.
//!
//! Text admission serializes writers across persistence and rollback.
//! A dropped future compensates its CRDT writes before releasing admission.
//! Compensation also enters the outbound stream, matching graph units.
//!
//! StorageEngine provides no ambiguous-commit or cancellation guarantee.
//! Rollback restores memory on errors and cancellation, without undoing a backend commit.
//! SQL valid time spans `[i64::MIN, i64::MAX)`.

use std::collections::HashSet;

use nodedb_fts::UNVERSIONED;
use nodedb_types::Namespace;
use tokio::sync::RwLockReadGuard;

use crate::engine::crdt::CrdtEngine;
use crate::engine::crdt::engine::{CrdtUnit, CrdtUnitWrite};
use crate::engine::document::history::key::latest_version_key;
use crate::engine::document::history::ops::{VersionWrite, is_bitemporal, write_versions};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::index::document::row_value;
use crate::nodedb::LockExt;
use crate::nodedb::convert::{document_to_msgpack, loro_value_to_document};
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

/// A written document id and its body after the write, `None` when removed.
type PostImage<'i> = (&'i str, Option<Vec<u8>>);

/// One SQL write of one collection, from before its CRDT change until its
/// history versions and text entries commit.
pub(crate) struct HistoryWrite<'e> {
    /// Holds off an index build that reads the collection's history.
    /// `None` when the collection keeps no schemaless history.
    build: Option<RwLockReadGuard<'e, ()>>,
    /// The system-time ordinal of every version and text entry the write
    /// stores. `UNVERSIONED` when the collection keeps no history.
    ordinal: i64,
    crdt: &'e std::sync::Mutex<CrdtEngine>,
    units: Vec<(CrdtUnit, bool)>,
    _permit: &'e TextMutationPermit,
}

impl<'e> HistoryWrite<'e> {
    /// Start a SQL write of `collection`. Call it before the CRDT change.
    ///
    /// `permit` proves the caller holds text mutation admission. That
    /// admission serializes the write against every other source write.
    pub(crate) async fn begin<S: StorageEngine>(
        engine: &'e LiteQueryEngine<S>,
        permit: &'e TextMutationPermit,
        collection: &str,
    ) -> Result<Self, LiteError> {
        let _permit = permit;
        let keeps_history = engine.strict.schema(collection).is_none()
            && is_bitemporal(&*engine.storage, collection).await?;
        if !keeps_history {
            return Ok(Self {
                build: None,
                ordinal: UNVERSIONED,
                crdt: &engine.crdt,
                units: Vec::new(),
                _permit: permit,
            });
        }
        let build = engine.indexes.bitemporal_build.read().await;
        Ok(Self {
            build: Some(build),
            ordinal: next_system_ordinal(),
            crdt: &engine.crdt,
            units: Vec::new(),
            _permit: permit,
        })
    }

    /// Apply rows while retaining their undo through history persistence.
    pub(crate) fn apply(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
    ) -> Result<(), LiteError> {
        self.apply_with_sync(crdt, collection, rows, true)
    }

    /// Retain the original sync decision through persistence and compensation.
    pub(crate) fn apply_with_sync(
        &mut self,
        crdt: &mut CrdtEngine,
        collection: &str,
        rows: &[(&str, CrdtUnitWrite<'_>)],
        sync: bool,
    ) -> Result<(), LiteError> {
        let unit = if sync {
            crdt.apply_unit(collection, rows)?
        } else {
            crdt.with_queue_suppressed(|crdt| crdt.apply_unit(collection, rows))?
        };
        if self.keeps_history() {
            self.units.push((unit, sync));
        }
        Ok(())
    }

    fn revert(&mut self) -> Result<(), LiteError> {
        let mut crdt = self.crdt.lock_or_recover();
        let mut first = None;
        for (unit, sync) in self.units.drain(..).rev() {
            let reverted = if sync {
                crdt.revert_unit(unit)
            } else {
                crdt.with_queue_suppressed(|crdt| crdt.revert_unit(unit))
            };
            if let Err(error) = reverted {
                first.get_or_insert(error);
            }
        }
        first.map_or(Ok(()), Err)
    }

    /// Keep CRDT writes after storage succeeds, or compensate after its error.
    pub(crate) fn finish_persistence(
        &mut self,
        result: Result<(), LiteError>,
    ) -> Result<(), LiteError> {
        match result {
            Ok(()) => {
                self.units.clear();
                Ok(())
            }
            Err(error) => Err(match self.revert() {
                Ok(()) => error,
                Err(revert) => LiteError::Storage {
                    detail: format!("{error}; {revert}"),
                },
            }),
        }
    }

    /// The ordinal the write's text entries take. `UNVERSIONED` when the
    /// collection keeps no history.
    pub(crate) fn ordinal(&self) -> i64 {
        self.ordinal
    }

    /// Whether the collection keeps history of this write.
    pub(crate) fn keeps_history(&self) -> bool {
        self.build.is_some()
    }

    /// Append the version each of `doc_ids` holds after the write.
    ///
    /// A document the CRDT store holds takes a live version of its fields,
    /// and its index entries are live again. A document it lacks takes a
    /// delete, when its history holds a live version. A collection that
    /// keeps no history appends nothing. Call it after the CRDT guard ends.
    pub(crate) async fn record<'i, S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        collection: &str,
        doc_ids: impl IntoIterator<Item = &'i str>,
    ) -> Result<(), LiteError> {
        if !self.keeps_history() {
            return Ok(());
        }
        let mut seen = HashSet::new();
        let ids: Vec<&str> = doc_ids.into_iter().filter(|id| seen.insert(*id)).collect();
        if ids.is_empty() {
            return Ok(());
        }
        let bodies = post_images(engine, collection, &ids)?;
        let mut versions = Vec::with_capacity(bodies.len());
        for &(doc_id, ref body) in &bodies {
            if let Some(body) = body {
                versions.push(VersionWrite::Live {
                    doc_id,
                    body: body.as_slice(),
                    valid_from_ms: i64::MIN,
                    valid_until_ms: i64::MAX,
                });
            } else if has_live_version(&*engine.storage, collection, doc_id).await? {
                versions.push(VersionWrite::Tombstone {
                    doc_id,
                    valid_from_ms: i64::MIN,
                });
            }
        }
        self.finish_persistence(
            write_versions(&*engine.storage, collection, self.ordinal, &versions).await,
        )?;
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        for &(id, ref body) in &bodies {
            if body.is_some() {
                engine.indexes.revive(collection, id);
            }
        }
        engine
            .indexes
            .resync(collection, ids.iter().copied(), |id| {
                crdt.read(collection, id).map(|row| row_value(&row))
            });
        Ok(())
    }
}

/// The MessagePack body each of `ids` holds in the CRDT store, `None` for a
/// removed document. A held document leaves the index tombstone set, and
/// its index entries follow its row.
fn post_images<'i, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    ids: &[&'i str],
) -> Result<Vec<PostImage<'i>>, LiteError> {
    let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    let mut bodies = Vec::with_capacity(ids.len());
    for id in ids {
        let body = crdt
            .read(collection, id)
            .map(|row| document_to_msgpack(&loro_value_to_document(id, &row)));
        bodies.push((*id, body));
    }
    Ok(bodies)
}

/// Whether the history of `doc_id` ends in a live version.
async fn has_live_version<S: StorageEngine>(
    storage: &S,
    collection: &str,
    doc_id: &str,
) -> Result<bool, LiteError> {
    Ok(storage
        .get(
            Namespace::LatestVersion,
            &latest_version_key(collection, doc_id),
        )
        .await?
        .is_some())
}

impl Drop for HistoryWrite<'_> {
    fn drop(&mut self) {
        if !self.units.is_empty()
            && let Err(error) = self.revert()
        {
            tracing::error!(%error, "document history rollback failed");
        }
    }
}
