// SPDX-License-Identifier: BUSL-1.1

//! What each flush writes for the CRDT layer: an incremental update in the
//! common case, a full snapshot only when the updates have earned one.
//!
//! A Loro snapshot export costs O(document). Writing one per flush therefore
//! costs the size of the whole collection every `auto_flush_ms`, whatever the
//! write rate was — the term that produced both unbounded file growth and a
//! flush that held the reader-visible lock for all wall time. An update export
//! costs O(new operations), so the same tick under the same load writes what
//! actually changed.
//!
//! The base snapshot is still rewritten periodically. Restore replays every
//! delta written since the base, so letting deltas accumulate without bound
//! moves the cost from flush to open. Rewriting once the deltas reach a
//! fraction of the base keeps that replay bounded by roughly the same
//! fraction, and amortises the O(document) export over the writes that made it
//! necessary.

use super::cell::CrdtCell;
use super::sync_checkpoint::{SyncStatePersisted, SyncStateWrite};
use super::types::{CrdtEngine, DELTA_CHECKPOINT_MIN_BYTES, DELTA_CHECKPOINT_RATIO};
use crate::error::LiteError;
use crate::nodedb::LockExt;

/// One CRDT write a flush must perform, with the frontier it covers.
pub struct CrdtWrite {
    /// Collection this write belongs to.
    pub collection: String,
    /// Whether this is a fresh base snapshot or an update on top of one.
    pub kind: CrdtWriteKind,
    /// Payload, unwrapped — the caller adds whatever framing storage needs.
    /// Empty for [`CrdtWriteKind::Rows`], whose payload is `rows`.
    pub bytes: Vec<u8>,
    /// Row writes of a [`CrdtWriteKind::Rows`] write. Empty for every other kind.
    pub rows: Vec<LocalRowWrite>,
    /// Frontier the payload was exported at. Report it back through
    /// [`CrdtEngine::mark_persisted`] once the write has committed.
    pub version: loro::VersionVector,
    /// Compaction epoch the collection was at when this was planned. A
    /// compaction landing before the write commits makes the payload stale in
    /// a way the frontier cannot show, since compaction leaves the frontier
    /// where it was; the epoch is what distinguishes the two.
    pub epoch: u64,
    revision: u64,
    row_revisions: Vec<(String, u64)>,
    /// Optional sync-authoring state write for this collection.
    pub sync: Option<SyncStateWrite>,
}

/// One document row a local-only write stores or removes.
pub struct LocalRowWrite {
    /// Storage key of the row.
    pub key: Vec<u8>,
    /// Encoded current value. `None` removes the row.
    pub body: Option<Vec<u8>>,
}

/// Which of the three shapes a [`CrdtWrite`] carries.
#[derive(Clone, Copy, Debug)]
pub enum CrdtWriteKind {
    /// A full snapshot that supersedes the base and the `superseded_deltas`
    /// deltas written on top of it. Those must be deleted in the same batch,
    /// or a later restore replays updates the new base already contains.
    Checkpoint { superseded_deltas: u64 },
    /// An update from the previously persisted frontier, stored under `seq`.
    Delta { seq: u64 },
    /// Local-only rows: each changed document's current value, or its
    /// removal. `marker` also stores the collection marker.
    Rows { marker: bool },
    /// Only `sync` changed while the merged view's frontier stayed current.
    SyncOnly,
}

/// A committed [`CrdtWrite`], reported back so the engine can advance its
/// bookkeeping. Carries the payload's length rather than the payload.
pub struct CrdtPersisted {
    /// Collection the committed write belongs to.
    pub collection: String,
    /// Whether it was a fresh base snapshot or an update on top of one.
    pub kind: CrdtWriteKind,
    /// Length of the payload that was written.
    pub bytes: usize,
    /// Frontier the payload was exported at.
    pub version: loro::VersionVector,
    /// Compaction epoch the write was planned at — see [`CrdtWrite::epoch`].
    pub epoch: u64,
    revision: u64,
    row_revisions: Vec<(String, u64)>,
    sync: Option<SyncStatePersisted>,
}

impl CrdtWrite {
    /// Describe this write without holding on to its payload.
    pub fn persisted(&self) -> CrdtPersisted {
        CrdtPersisted {
            collection: self.collection.clone(),
            kind: self.kind,
            bytes: self.bytes.len(),
            version: self.version.clone(),
            epoch: self.epoch,
            revision: self.revision,
            row_revisions: self.row_revisions.clone(),
            sync: self.sync.as_ref().map(SyncStateWrite::persisted),
        }
    }

    /// A local-only rows write. `row_revisions` are the dirty marks it clears.
    pub(super) fn local_rows(
        collection: &str,
        marker: bool,
        rows: Vec<LocalRowWrite>,
        row_revisions: Vec<(String, u64)>,
        epoch: u64,
        revision: u64,
    ) -> Self {
        Self {
            collection: collection.to_owned(),
            kind: CrdtWriteKind::Rows { marker },
            bytes: Vec::new(),
            rows,
            version: loro::VersionVector::default(),
            epoch,
            revision,
            row_revisions,
            sync: None,
        }
    }

    /// Bytes this write stores, its row payloads included.
    pub fn payload_len(&self) -> usize {
        let sync_len = self.sync.as_ref().map_or(0, |s| s.bytes.len());
        self.rows
            .iter()
            .fold(self.bytes.len().saturating_add(sync_len), |bytes, row| {
                bytes
                    .saturating_add(row.key.len())
                    .saturating_add(row.body.as_ref().map_or(0, Vec::len))
            })
    }
}

impl CrdtEngine {
    /// Plan `collection`'s write from `state` and optional `sync_state`. Local-only mode plans rows.
    pub(super) fn plan_collection_state(
        &self,
        collection: &str,
        state: &nodedb_crdt::CrdtState,
        sync_state: Option<&nodedb_crdt::CrdtState>,
    ) -> Result<Option<CrdtWrite>, LiteError> {
        if self.local_only {
            // A prepared candidate stores this collection's dirty rows from
            // its fork, which can hold newer values than the live document.
            if self.collection_is_prepared(collection) {
                return Ok(None);
            }
            return self.plan_collection_rows(collection, state, std::iter::empty());
        }
        let view_write = self.plan_loro_state(collection, state)?;
        let sync_write = match sync_state {
            Some(sync) => self.plan_sync_loro_state(collection, sync)?,
            None => None,
        };
        match (view_write, sync_write) {
            (Some(mut write), sync) => {
                write.sync = sync;
                Ok(Some(write))
            }
            (None, Some(sync)) => Ok(Some(CrdtWrite {
                collection: collection.to_owned(),
                kind: CrdtWriteKind::SyncOnly,
                bytes: Vec::new(),
                rows: Vec::new(),
                version: loro::VersionVector::default(),
                epoch: sync.epoch,
                revision: self
                    .persistence_revisions
                    .get(collection)
                    .copied()
                    .unwrap_or(0),
                row_revisions: Vec::new(),
                sync: Some(sync),
            })),
            (None, None) => Ok(None),
        }
    }

    /// Plan a Loro checkpoint or update.
    fn plan_loro_state(
        &self,
        collection: &str,
        state: &nodedb_crdt::CrdtState,
    ) -> Result<Option<CrdtWrite>, LiteError> {
        let version = state.oplog_version_vector();
        let persisted = self.flushed_versions.get(collection);
        if persisted == Some(&version) {
            return Ok(None);
        }
        let seq = self.next_delta_seq.get(collection).copied().unwrap_or(0);
        let (kind, bytes) = match persisted {
            Some(from) if !self.checkpoint_is_due(collection) => {
                let bytes = state.export_updates_since(from).map_err(|error| {
                    LiteError::crdt(&format!("delta export for '{collection}'"), error)
                })?;
                (CrdtWriteKind::Delta { seq }, bytes)
            }
            _ => (
                CrdtWriteKind::Checkpoint {
                    superseded_deltas: seq,
                },
                self.export_one(collection, state)?,
            ),
        };
        Ok(Some(CrdtWrite {
            collection: collection.to_owned(),
            kind,
            bytes,
            rows: Vec::new(),
            version,
            epoch: self.state_epoch(collection),
            revision: self
                .persistence_revisions
                .get(collection)
                .copied()
                .unwrap_or(0),
            row_revisions: Vec::new(),
            sync: None,
        }))
    }

    /// Decide what every collection needs written and export it.
    ///
    /// A collection whose oplog frontier has not moved since its last
    /// persisted write is absent from the result entirely, so an idle store
    /// exports nothing. A collection that has moved yields either an update
    /// since that frontier, or — when it has no base yet, or its accumulated
    /// deltas have reached [`DELTA_CHECKPOINT_RATIO`] of the base — a fresh
    /// full snapshot.
    ///
    /// Pass the committed writes back through [`Self::mark_persisted`]; until
    /// then the engine still considers them outstanding, so a failed batch is
    /// retried rather than silently skipped.
    pub fn plan_persistence(&self) -> Result<Vec<CrdtWrite>, LiteError> {
        let mut out = Vec::new();
        for (collection, cell) in &self.states {
            let write = match cell.as_ref() {
                CrdtCell::Local(local) => {
                    if self.collection_is_prepared(collection) {
                        None
                    } else {
                        self.plan_local_rows_from_state(collection, local)?
                    }
                }
                CrdtCell::Crdt(state_mutex) => {
                    let state = state_mutex.lock_or_recover();
                    match self.sync_states.get(collection) {
                        Some(sync) => sync.try_with_state("plan_persistence", |sync_state| {
                            self.plan_collection_state(collection, &state, Some(sync_state))
                        })??,
                        None => self.plan_collection_state(collection, &state, None)?,
                    }
                }
            };
            if let Some(write) = write {
                out.push(write);
            }
        }
        Ok(out)
    }

    /// Whether any collection frontier, pending delta, or retirement needs flushing.
    pub fn has_dirty_state(&self) -> bool {
        if self.has_unpersisted_deltas() || self.pending_retirements().next().is_some() {
            return true;
        }
        if self.local_only {
            return self.states.keys().any(|collection| {
                !self.collection_is_prepared(collection)
                    && (!self.local_marked.contains(collection)
                        || self
                            .local_dirty
                            .get(collection)
                            .is_some_and(|dirty| !dirty.is_empty()))
            });
        }
        self.plan_persistence()
            .map(|v| !v.is_empty())
            .unwrap_or(true)
    }

    /// Compaction epoch a collection is currently at. Absent means never
    /// compacted, which is epoch zero.
    pub(in crate::engine::crdt) fn state_epoch(&self, collection: &str) -> u64 {
        self.state_epochs.get(collection).copied().unwrap_or(0)
    }

    /// Record that a collection's document has been structurally rewritten, so
    /// any write planned against the previous form is no longer describable by
    /// its frontier. See [`CrdtEngine::state_epochs`].
    pub(in crate::engine::crdt) fn advance_state_epoch(&mut self, collection: &str) {
        *self.state_epochs.entry(collection.to_string()).or_insert(0) += 1;
    }

    /// Advance the bookkeeping for writes that are now durable.
    ///
    /// A write whose collection was compacted between the plan and the commit
    /// is discarded rather than recorded: the bytes on disk describe a document
    /// that no longer exists, and the marks compaction dropped must stay
    /// dropped so the next flush writes a fresh checkpoint.
    ///
    /// Call only after the batch has committed — see [`Self::plan_persistence`].
    pub fn mark_persisted(&mut self, persisted: impl IntoIterator<Item = CrdtPersisted>) {
        for entry in persisted {
            if let Some(sync_entry) = entry.sync {
                self.mark_sync_persisted(&entry.collection, sync_entry);
            }
            if matches!(entry.kind, CrdtWriteKind::SyncOnly) {
                continue;
            }
            // Rows store values, not a document form, so a rebuild since the
            // plan leaves them valid.
            let form_changed = !matches!(entry.kind, CrdtWriteKind::Rows { .. })
                && self.state_epoch(&entry.collection) != entry.epoch;
            if form_changed
                || self
                    .persistence_revisions
                    .get(&entry.collection)
                    .copied()
                    .unwrap_or(0)
                    != entry.revision
            {
                continue;
            }
            match entry.kind {
                CrdtWriteKind::Checkpoint { .. } => {
                    self.checkpoint_bytes
                        .insert(entry.collection.clone(), entry.bytes);
                    self.delta_bytes.insert(entry.collection.clone(), 0);
                    self.next_delta_seq.insert(entry.collection.clone(), 0);
                }
                CrdtWriteKind::Delta { seq } => {
                    *self
                        .delta_bytes
                        .entry(entry.collection.clone())
                        .or_insert(0) += entry.bytes;
                    self.next_delta_seq
                        .insert(entry.collection.clone(), seq + 1);
                }
                CrdtWriteKind::Rows { marker } => {
                    if marker {
                        self.local_marked.insert(entry.collection.clone());
                    }
                    self.clear_persisted_rows(&entry.collection, &entry.row_revisions);
                    *self
                        .persistence_revisions
                        .entry(entry.collection.clone())
                        .or_default() += 1;
                    continue;
                }
                CrdtWriteKind::SyncOnly => unreachable!("handled above"),
            }
            *self
                .persistence_revisions
                .entry(entry.collection.clone())
                .or_default() += 1;
            self.flushed_versions
                .insert(entry.collection, entry.version);
        }
    }

    /// Seed the bookkeeping from what restore found on disk, so the first
    /// flush after an open does not rewrite a base that is already current.
    pub fn adopt_persisted_state(
        &mut self,
        collection: &str,
        version: loro::VersionVector,
        checkpoint_bytes: usize,
        delta_bytes: usize,
        next_delta_seq: u64,
    ) {
        *self
            .persistence_revisions
            .entry(collection.to_owned())
            .or_default() += 1;
        self.flushed_versions
            .insert(collection.to_string(), version);
        self.checkpoint_bytes
            .insert(collection.to_string(), checkpoint_bytes);
        self.delta_bytes.insert(collection.to_string(), delta_bytes);
        self.next_delta_seq
            .insert(collection.to_string(), next_delta_seq);
    }

    /// Whether this collection's accumulated deltas have grown enough to be
    /// worth folding back into the base.
    ///
    /// The floor matters as much as the ratio: a fraction of a small document
    /// is a few hundred bytes, which would put us back to a full rewrite per
    /// flush for exactly the collections where the delta path is cheapest.
    fn checkpoint_is_due(&self, collection: &str) -> bool {
        let Some(&base) = self.checkpoint_bytes.get(collection) else {
            return true;
        };
        let accumulated = self.delta_bytes.get(collection).copied().unwrap_or(0);
        accumulated >= (base / DELTA_CHECKPOINT_RATIO).max(DELTA_CHECKPOINT_MIN_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::CrdtEngine;
    use loro::LoroValue;

    /// Compaction replaces a document without moving its frontier, so a flush that
    /// planned against the previous form cannot be recognised as stale by frontier
    /// alone. A compaction landing while the batch commits must leave the
    /// collection needing a fresh checkpoint.
    #[test]
    fn a_compaction_during_a_flush_is_not_undone_by_its_acknowledgement() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine
            .upsert("users", "u1", &[("n", LoroValue::I64(1))])
            .unwrap();

        let plan = engine.plan_persistence().unwrap();
        assert_eq!(plan.len(), 1);
        let persisted: Vec<_> = plan.iter().map(|write| write.persisted()).collect();

        // The batch is committing. Compaction discards the history underneath it.
        engine.compact_history().unwrap();

        engine.mark_persisted(persisted);

        let replan = engine.plan_persistence().unwrap();
        assert_eq!(
            replan.len(),
            1,
            "the compacted document is not what the in-flight batch wrote, so it must still be \
             planned for"
        );
        assert!(
            matches!(replan[0].kind, super::CrdtWriteKind::Checkpoint { .. }),
            "and as a fresh checkpoint — an update exported from the discarded history does not \
             apply to the base on disk"
        );
    }
}
