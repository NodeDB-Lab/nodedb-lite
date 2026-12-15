// SPDX-License-Identifier: Apache-2.0

//! The R-tree changes of a source unit, held until its durable commit.
//!
//! A unit stages each change here under its write admission. Staging checks
//! the changes against the live R-trees, reserves spatial memory for them,
//! and builds the source row writes of the unit's batch. The live R-trees
//! take the changes only after the batch commits, so a reader outside the
//! unit never sees an uncommitted geometry. An absent or unknown batch drops
//! them, and the live R-trees stay as they were.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Mutex};

/// Steps applied per lock hold outside the reader gate.
const SPATIAL_APPLY_CHUNK: usize = 64;

use nodedb_crs::CrsContext;
use nodedb_mem::ReservationToken;
use nodedb_spatial::TreeSrid;
use nodedb_types::geometry::{Srid, SridGeometry};

use crate::engine::fts::critical::CriticalCommits;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::SpatialIndexManager;
use super::{source, trust};

/// One change of a unit: `geometry` replaces the entry `doc_id` holds in
/// `collection.field`. `None`, or an EMPTY geometry, removes the entry.
#[derive(Clone, Debug)]
pub(crate) struct SpatialStep {
    pub(crate) collection: String,
    pub(crate) field: String,
    pub(crate) doc_id: String,
    pub(crate) geometry: Option<SridGeometry>,
}

impl SpatialStep {
    /// A step that indexes `geometry` for `doc_id` in `collection.field`.
    pub(crate) fn put(collection: &str, field: &str, doc_id: &str, geometry: SridGeometry) -> Self {
        Self {
            collection: collection.to_owned(),
            field: field.to_owned(),
            doc_id: doc_id.to_owned(),
            geometry: Some(geometry),
        }
    }

    /// A step that removes the entry of `doc_id` in `collection.field`.
    pub(crate) fn remove(collection: &str, field: &str, doc_id: &str) -> Self {
        Self {
            collection: collection.to_owned(),
            field: field.to_owned(),
            doc_id: doc_id.to_owned(),
            geometry: None,
        }
    }

    /// The geometry the step indexes. `None` for a removal.
    fn indexed(&self) -> Option<&SridGeometry> {
        self.geometry
            .as_ref()
            .filter(|geometry| !geometry.is_empty())
    }
}

/// Refuse a step whose geometry names an SRID `crs` does not define, with
/// `DataException`. The SRID of each field's tree is checked at commit.
pub(crate) fn check_srids(steps: &[SpatialStep], crs: &CrsContext<'_>) -> Result<(), LiteError> {
    for geometry in steps.iter().filter_map(|step| step.geometry.as_ref()) {
        TreeSrid::resolve(geometry.srid, crs)?;
    }
    Ok(())
}

/// The shared state a prepared spatial unit checks and changes.
pub(crate) struct SpatialHandles {
    pub(crate) spatial: Arc<Mutex<SpatialIndexManager>>,
    pub(crate) commits: Arc<CriticalCommits>,
    pub(crate) crs: CrsContext<'static>,
}

/// The staged R-tree changes of one unit, with the source row writes of its
/// batch and the spatial memory they hold until the commit resolves.
pub(crate) struct PreparedSpatialMutation {
    handles: SpatialHandles,
    /// The system-time ordinal every step stamps.
    ordinal: i64,
    /// The collections whose every entry leaves first, in staging order.
    clears: Vec<String>,
    /// The collections whose R-trees leave completely, in staging order.
    drops: Vec<String>,
    /// The collections the unit clears, and the collections another part of
    /// the same batch clears before this unit applies. The checks treat
    /// their trees as empty.
    cleared: HashSet<String>,
    /// The SRID each `collection` -> `field` tree holds after the staged
    /// steps, for every field a staged step indexes into.
    bound: HashMap<String, HashMap<String, Srid>>,
    /// The number of entries the staged steps add.
    entries: u64,
    steps: VecDeque<SpatialStep>,
    writes: Vec<WriteOp>,
    reservations: Vec<ReservationToken>,
    first_error: Option<LiteError>,
}

impl PreparedSpatialMutation {
    /// An empty unit whose steps stamp `ordinal`. The caller draws it under
    /// the write admission it holds until the commit resolves.
    pub(crate) fn new(handles: SpatialHandles, ordinal: i64) -> Self {
        Self {
            handles,
            ordinal,
            clears: Vec::new(),
            drops: Vec::new(),
            cleared: HashSet::new(),
            bound: HashMap::new(),
            entries: 0,
            steps: VecDeque::new(),
            writes: Vec::new(),
            reservations: Vec::new(),
            first_error: None,
        }
    }

    /// Whether the unit changes nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.clears.is_empty() && self.drops.is_empty() && self.steps.is_empty()
    }

    /// The CRS context used to validate and project geometries.
    pub(crate) fn crs_mut(&mut self) -> &mut CrsContext<'static> {
        &mut self.handles.crs
    }

    /// Stage `steps` after every step staged before.
    ///
    /// Fails with `DataException` for an SRID no CRS defines, with
    /// `MixedSrid` for a geometry in another SRID than its field's tree
    /// holds, with `ProgramLimitExceeded` when the entry ID space is full,
    /// and with `Backpressure` when spatial memory refuses the staged rows.
    /// A refusal stages nothing.
    pub(crate) fn stage(&mut self, steps: Vec<SpatialStep>) -> Result<(), LiteError> {
        if steps.is_empty() {
            return Ok(());
        }
        let mut writes = Vec::with_capacity(steps.len());
        for step in &steps {
            writes.push(match step.indexed() {
                Some(geometry) => source::put_op(
                    &step.collection,
                    &step.field,
                    &step.doc_id,
                    geometry,
                    self.ordinal,
                )?,
                None => source::delete_op(&step.collection, &step.field, &step.doc_id)?,
            });
        }
        let bytes = writes.iter().fold(0usize, |bytes, write| {
            let (key, value) = match write {
                WriteOp::Put { key, value, .. } => (key.len(), value.len()),
                WriteOp::Delete { key, .. } => (key.len(), 0),
            };
            bytes
                .saturating_add(key)
                .saturating_add(value)
                .saturating_add(std::mem::size_of::<SpatialStep>())
        });
        let (delta, reservation) = {
            let live = self.handles.spatial.lock_or_recover();
            let delta = self.check(&live, &steps)?;
            let reservation = live
                .memory()
                .reserve(bytes)
                .map_err(|error| LiteError::Backpressure {
                    detail: format!(
                        "staging spatial index changes needs {bytes} bytes: {error}. Increase the spatial memory budget"
                    ),
                })?;
            (delta, reservation)
        };
        self.record(delta);
        self.reservations.push(reservation);
        self.steps.extend(steps);
        self.writes.extend(writes);
        Ok(())
    }

    /// Stage the removal of every entry of `collection`, before every step.
    /// The batch removes every source row of the collection. A collection
    /// with no tree and no source row stages nothing.
    ///
    /// Returns a removal step for each source row, for the sync push.
    pub(crate) async fn clear<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
    ) -> Result<Vec<SpatialStep>, LiteError> {
        self.retire_collection(storage, collection, false).await
    }

    /// Stage the complete removal of every R-tree and source row of `collection`.
    pub(crate) async fn drop_collection<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
    ) -> Result<Vec<SpatialStep>, LiteError> {
        self.retire_collection(storage, collection, true).await
    }

    async fn retire_collection<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        drop_trees: bool,
    ) -> Result<Vec<SpatialStep>, LiteError> {
        if self.steps.iter().any(|step| step.collection == collection) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "a spatial unit staged a clear of '{collection}' after a change to it"
                ),
            });
        }
        let deletes = source::collection_deletes(storage, collection).await?;
        if deletes.is_empty()
            && !self
                .handles
                .spatial
                .lock_or_recover()
                .has_collection(collection)
        {
            return Ok(Vec::new());
        }
        let removed = removals(&deletes);
        if drop_trees {
            self.drops.push(collection.to_owned());
        } else {
            self.clears.push(collection.to_owned());
        }
        self.cleared.insert(collection.to_owned());
        self.writes.extend(deletes);
        Ok(removed)
    }

    /// Check later steps as if every tree of `collection` holds nothing.
    /// Another part of the same batch clears the collection and publishes
    /// before this unit applies, as a block's TRUNCATE does at COMMIT.
    pub(crate) fn cleared_before(&mut self, collection: &str) {
        self.cleared.insert(collection.to_owned());
    }

    /// The source row writes of the unit's batch, with the incomplete
    /// checkpoint state when the unit changes anything.
    pub(crate) fn take_writes(&mut self) -> Result<Vec<WriteOp>, LiteError> {
        let mut writes = std::mem::take(&mut self.writes);
        if !self.is_empty() {
            writes.push(trust::incomplete_op()?);
        }
        Ok(writes)
    }

    /// Check `steps` against `live` and the state of the staged steps, in
    /// order. Returns what `steps` add to that state, and changes nothing.
    ///
    /// The unit holds its write admission from `new` until the commit
    /// resolves, so the live trees do not change between stage calls. A
    /// field a staged step indexes into keeps the SRID that step bound.
    fn check<'a>(
        &self,
        live: &SpatialIndexManager,
        steps: &'a [SpatialStep],
    ) -> Result<StageDelta<'a>, LiteError> {
        let mut bound: HashMap<(&str, &str), Srid> = HashMap::new();
        let mut added = 0u64;
        for step in steps {
            let Some(geometry) = &step.geometry else {
                continue;
            };
            TreeSrid::resolve(geometry.srid, &self.handles.crs)?;
            if geometry.is_empty() {
                continue;
            }
            added = added.saturating_add(1);
            let key = (step.collection.as_str(), step.field.as_str());
            let staged = self
                .bound
                .get(key.0)
                .and_then(|fields| fields.get(key.1))
                .copied();
            let held = staged.or_else(|| bound.get(&key).copied()).or_else(|| {
                if self.cleared.contains(key.0) {
                    None
                } else {
                    live.bound_srid(key.0, key.1)
                }
            });
            if let Some(srid) = held
                && srid != geometry.srid
            {
                return Err(LiteError::MixedSrid {
                    collection: step.collection.clone(),
                    field: step.field.clone(),
                    index_srid: srid.code(),
                    row_srid: geometry.srid.code(),
                });
            }
            if staged.is_none() {
                bound.entry(key).or_insert(geometry.srid);
            }
        }
        let entries = self.entries.saturating_add(added);
        live.check_entry_room(entries)?;
        Ok(StageDelta { bound, entries })
    }

    /// Add what a checked stage call binds and counts to the staged state.
    fn record(&mut self, delta: StageDelta<'_>) {
        for ((collection, field), srid) in delta.bound {
            self.bound
                .entry(collection.to_owned())
                .or_default()
                .insert(field.to_owned(), srid);
        }
        self.entries = delta.entries;
    }

    fn apply_chunks(&mut self) {
        if !self.clears.is_empty() || !self.drops.is_empty() || !self.cleared.is_empty() {
            return;
        }
        while self.apply_chunk(SPATIAL_APPLY_CHUNK) {}
    }

    fn apply_chunk(&mut self, limit: usize) -> bool {
        if self.steps.is_empty() || limit == 0 {
            return false;
        }
        let mut live = self.handles.spatial.lock_or_recover();
        let mut applied = 0;
        while applied < limit {
            let Some(step) = self.steps.pop_front() else {
                break;
            };
            if let Err(error) = apply_step(&mut live, step, &self.handles.crs, self.ordinal) {
                self.first_error.get_or_insert(error);
            }
            applied += 1;
        }
        !self.steps.is_empty()
    }

    /// Apply every staged change to the live R-trees: each clear, then each
    /// step in staging order.
    ///
    /// The batch is durable, so a refusal leaves the live R-trees behind it.
    /// The first refusal fences source commits after the gate: the database
    /// takes no write until it reopens, and the reopen rebuilds from the
    /// source rows. Every later change still applies. The cleared trees and
    /// the unit itself drop after the gate.
    fn expose_into(mut self, notes: &mut PublishNotes) {
        let mut first_error = self.first_error.take();
        {
            let mut live = self.handles.spatial.lock_or_recover();
            for collection in &self.clears {
                notes.defer_drop(live.clear_collection(collection));
                self.handles.commits.snapshots.bump_structural(collection);
            }
            for collection in &self.drops {
                notes.defer_drop(live.drop_collection(collection));
                self.handles.commits.snapshots.bump_structural(collection);
            }
            while let Some(step) = self.steps.pop_front() {
                if let Err(error) = apply_step(&mut live, step, &self.handles.crs, self.ordinal) {
                    first_error.get_or_insert(error);
                }
            }
        }
        if let Some(error) = first_error {
            let commits = Arc::clone(&self.handles.commits);
            notes.after_gate(move || {
                let detail = format!(
                    "the spatial index refused a committed write: {error}. Reopen the database before writing"
                );
                tracing::error!(%detail, "fenced source commits after a spatial index refusal");
                commits.fence(detail);
            });
        }
        notes.defer_drop(self);
    }
}

fn apply_step(
    live: &mut SpatialIndexManager,
    step: SpatialStep,
    crs: &CrsContext<'_>,
    ordinal: i64,
) -> Result<(), LiteError> {
    match &step.geometry {
        Some(geometry) => live.index_document(
            &step.collection,
            &step.field,
            &step.doc_id,
            geometry,
            crs,
            ordinal,
        ),
        None => {
            live.remove_document(&step.collection, &step.field, &step.doc_id, ordinal);
            Ok(())
        }
    }
}

/// What one checked stage call adds to the staged state.
struct StageDelta<'a> {
    /// The SRID each newly bound `(collection, field)` tree holds.
    bound: HashMap<(&'a str, &'a str), Srid>,
    /// The number of entries every staged step adds, this call included.
    entries: u64,
}

/// A removal step for each source row `deletes` removes.
pub(crate) fn removals(deletes: &[WriteOp]) -> Vec<SpatialStep> {
    deletes
        .iter()
        .filter_map(|write| match write {
            WriteOp::Delete { key, .. } => source::decode_key(key),
            WriteOp::Put { .. } => None,
        })
        .map(|(collection, field, doc_id)| SpatialStep::remove(&collection, &field, &doc_id))
        .collect()
}

impl PreparedSourcePublication for PreparedSpatialMutation {
    fn apply(&mut self, _commit: CommitId) {
        self.apply_chunks();
    }

    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        self.expose_into(&mut notes);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

impl SourceCommitFinalizer for PreparedSpatialMutation {
    fn apply(&mut self, _commit: CommitId) {
        self.apply_chunks();
    }

    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        (*self).expose_into(&mut notes);
        notes
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;
