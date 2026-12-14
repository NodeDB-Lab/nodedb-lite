// SPDX-License-Identifier: BUSL-1.1

//! Persistence planning, restore helpers, and bookkeeping for `sync_states`.

use std::sync::Arc;

use nodedb_crdt::{CrdtState, ImportAdmission};

use super::cell::CrdtCell;
use super::lifecycle::TrackedImport;
use super::types::{CrdtEngine, DELTA_CHECKPOINT_MIN_BYTES, DELTA_CHECKPOINT_RATIO};
use crate::error::LiteError;

/// Whether a persisted sync-authoring write is a base checkpoint or an update.
#[derive(Clone, Copy, Debug)]
pub enum SyncWriteKind {
    Checkpoint { superseded_deltas: u64 },
    Delta { seq: u64 },
}

/// Sync-authoring Loro payload planned alongside a collection's view write.
pub struct SyncStateWrite {
    pub kind: SyncWriteKind,
    pub bytes: Vec<u8>,
    pub version: loro::VersionVector,
    pub epoch: u64,
    revision: u64,
}

/// Receipt for a committed [`SyncStateWrite`].
pub struct SyncStatePersisted {
    pub kind: SyncWriteKind,
    pub bytes: usize,
    pub version: loro::VersionVector,
    pub epoch: u64,
    revision: u64,
}

impl SyncStateWrite {
    pub fn persisted(&self) -> SyncStatePersisted {
        SyncStatePersisted {
            kind: self.kind,
            bytes: self.bytes.len(),
            version: self.version.clone(),
            epoch: self.epoch,
            revision: self.revision,
        }
    }
}

impl CrdtEngine {
    /// Plan a checkpoint or incremental update for `collection`'s sync-authoring
    /// document when its frontier has moved since the last persisted write.
    pub(super) fn plan_sync_loro_state(
        &self,
        collection: &str,
        sync_state: &CrdtState,
    ) -> Result<Option<SyncStateWrite>, LiteError> {
        let version = sync_state.oplog_version_vector();
        let persisted = self.sync_flushed_versions.get(collection);
        if persisted == Some(&version) {
            return Ok(None);
        }
        let seq = self
            .sync_next_delta_seq
            .get(collection)
            .copied()
            .unwrap_or(0);
        let (kind, bytes) = match persisted {
            Some(from) if !self.sync_checkpoint_is_due(collection) => {
                let bytes = sync_state.export_updates_since(from).map_err(|error| {
                    LiteError::crdt(&format!("sync delta export for '{collection}'"), error)
                })?;
                (SyncWriteKind::Delta { seq }, bytes)
            }
            _ => (
                SyncWriteKind::Checkpoint {
                    superseded_deltas: seq,
                },
                self.export_one(collection, sync_state)?,
            ),
        };
        Ok(Some(SyncStateWrite {
            kind,
            bytes,
            version,
            epoch: self.state_epoch(collection),
            revision: self
                .sync_persistence_revisions
                .get(collection)
                .copied()
                .unwrap_or(0),
        }))
    }

    pub(super) fn mark_sync_persisted(&mut self, collection: &str, entry: SyncStatePersisted) {
        if self.state_epoch(collection) != entry.epoch
            || self
                .sync_persistence_revisions
                .get(collection)
                .copied()
                .unwrap_or(0)
                != entry.revision
        {
            return;
        }
        match entry.kind {
            SyncWriteKind::Checkpoint { .. } => {
                self.sync_checkpoint_bytes
                    .insert(collection.to_owned(), entry.bytes);
                self.sync_delta_bytes.insert(collection.to_owned(), 0);
                self.sync_next_delta_seq.insert(collection.to_owned(), 0);
            }
            SyncWriteKind::Delta { seq } => {
                *self
                    .sync_delta_bytes
                    .entry(collection.to_owned())
                    .or_insert(0) += entry.bytes;
                self.sync_next_delta_seq
                    .insert(collection.to_owned(), seq + 1);
            }
        }
        *self
            .sync_persistence_revisions
            .entry(collection.to_owned())
            .or_default() += 1;
        self.sync_flushed_versions
            .insert(collection.to_owned(), entry.version);
    }

    /// Seed sync-state checkpoint accounting from what restore loaded on disk.
    pub fn adopt_persisted_sync_state(
        &mut self,
        collection: &str,
        version: loro::VersionVector,
        checkpoint_bytes: usize,
        delta_bytes: usize,
        next_delta_seq: u64,
    ) {
        *self
            .sync_persistence_revisions
            .entry(collection.to_owned())
            .or_default() += 1;
        self.sync_flushed_versions
            .insert(collection.to_owned(), version);
        self.sync_checkpoint_bytes
            .insert(collection.to_owned(), checkpoint_bytes);
        self.sync_delta_bytes
            .insert(collection.to_owned(), delta_bytes);
        self.sync_next_delta_seq
            .insert(collection.to_owned(), next_delta_seq);
    }

    pub(super) fn clear_sync_persistence_marks(&mut self, collection: Option<&str>) {
        match collection {
            Some(collection) => {
                self.sync_flushed_versions.remove(collection);
                self.sync_checkpoint_bytes.remove(collection);
                self.sync_delta_bytes.remove(collection);
            }
            None => {
                self.sync_flushed_versions.clear();
                self.sync_checkpoint_bytes.clear();
                self.sync_delta_bytes.clear();
            }
        }
    }

    fn sync_checkpoint_is_due(&self, collection: &str) -> bool {
        let Some(&base) = self.sync_checkpoint_bytes.get(collection) else {
            return true;
        };
        let accumulated = self.sync_delta_bytes.get(collection).copied().unwrap_or(0);
        accumulated >= (base / DELTA_CHECKPOINT_RATIO).max(DELTA_CHECKPOINT_MIN_BYTES)
    }

    /// Restore a collection's sync-authoring snapshot from durable storage at open.
    pub fn import_sync_snapshot(
        &mut self,
        collection: &str,
        snapshot: &[u8],
    ) -> Result<ImportAdmission, LiteError> {
        let admission = self
            .sync_state_mut(collection, |state| state.import_local(snapshot))?
            .map_err(|e| LiteError::crdt(&format!("sync snapshot import for '{collection}'"), e))?;
        super::lifecycle::warn_if_fully_trimmed(collection, "sync snapshot", &admission);
        Ok(admission)
    }

    /// Replay a persisted incremental update onto a collection's sync-authoring state at open.
    pub fn import_sync_local(
        &mut self,
        collection: &str,
        bytes: &[u8],
    ) -> Result<ImportAdmission, LiteError> {
        let admission = self
            .sync_state_mut(collection, |state| state.import_local(bytes))?
            .map_err(|e| LiteError::crdt(&format!("sync update import for '{collection}'"), e))?;
        super::lifecycle::warn_if_fully_trimmed(collection, "sync update", &admission);
        Ok(admission)
    }

    /// Migrate a pre-isolation collection whose `states` entry holds operations
    /// authored under `collection_peer_id` into `sync_states`.
    pub fn init_legacy_sync_state_from_view(
        &mut self,
        collection: &str,
    ) -> Result<bool, LiteError> {
        if self.sync_states.contains_key(collection) {
            return Ok(false);
        }
        let Some(view_cell) = self.states.get(collection) else {
            return Ok(false);
        };
        if view_cell.local().is_some() {
            return Ok(false);
        }
        let sync_peer = Self::collection_peer_id(self.peer_id, collection);
        let has_sync_ops = view_cell.try_with_state("legacy_sync_state", |state| {
            state
                .oplog_version_vector()
                .get(&sync_peer)
                .is_some_and(|&counter| counter > 0)
        })?;
        if !has_sync_ops {
            return Ok(false);
        }
        self.snapshot_exports
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let snapshot = view_cell.export_snapshot_for(collection, sync_peer)?;
        let state = CrdtState::from_local_snapshot(sync_peer, &snapshot)
            .map_err(|e| LiteError::crdt(&format!("legacy sync state '{collection}'"), e))?;
        self.sync_states
            .insert(collection.to_owned(), Arc::new(CrdtCell::new(state)));
        Ok(true)
    }

    /// Derive a non-sync Loro peer ID for `sync = false` mutations on `states`.
    /// Distinct from [`Self::collection_peer_id`] so local-only/snapshot writes
    /// never collide with `sync_states` operations.
    pub(in crate::engine::crdt) fn local_only_peer_id(peer_id: u64, collection: &str) -> u64 {
        const FNV_OFFSET_BASIS: u64 = 14695981039346656037;
        const FNV_PRIME: u64 = 1099511628211;

        let mut hash = FNV_OFFSET_BASIS;
        for byte in peer_id.to_le_bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        for byte in b"\0local-only\0" {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        for byte in collection.as_bytes() {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        let id = (hash & ((1u64 << 63) - 1)).max(1);
        let sync_id = Self::collection_peer_id(peer_id, collection);
        if id == sync_id {
            if id == ((1u64 << 63) - 1) { 1 } else { id + 1 }
        } else {
            id
        }
    }

    /// Mutate `collection`'s sync-authoring document via CoW, creating an empty
    /// one under `collection_peer_id` if absent.
    pub(in crate::engine::crdt) fn sync_state_mut<R>(
        &mut self,
        collection: &str,
        f: impl FnOnce(&CrdtState) -> R,
    ) -> Result<R, LiteError> {
        self.check_preparation_lease(collection)?;
        let out = match self.sync_states.get(collection) {
            Some(cell) if Arc::strong_count(cell) > 1 => {
                let forked = cell.fork_for_write().map_err(|err| {
                    LiteError::crdt(&format!("sync CoW fork for '{collection}'"), err)
                })?;
                let out = f(&forked);
                self.sync_states
                    .insert(collection.to_owned(), Arc::new(CrdtCell::new(forked)));
                out
            }
            Some(cell) => cell.try_with_state("sync_state", f)?,
            None => {
                let peer_id = Self::collection_peer_id(self.peer_id, collection);
                let state = CrdtState::new(peer_id).map_err(|err| {
                    LiteError::crdt(&format!("creating sync CrdtState for '{collection}'"), err)
                })?;
                let out = f(&state);
                self.sync_states
                    .insert(collection.to_owned(), Arc::new(CrdtCell::new(state)));
                out
            }
        };
        Ok(out)
    }

    /// Read a collection's sync-authoring cell inside the crate.
    pub(crate) fn sync_state(&self, collection: &str) -> Option<&Arc<CrdtCell>> {
        self.sync_states.get(collection)
    }

    /// Export a full Loro snapshot of `collection`'s sync-authoring document.
    /// Returns an empty vector when the collection has no sync-authoring document.
    pub fn export_sync_snapshot(&self, collection: &str) -> Result<Vec<u8>, LiteError> {
        let Some(cell) = self.sync_states.get(collection) else {
            return Ok(Vec::new());
        };
        self.snapshot_exports
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        cell.export_snapshot_for(
            collection,
            Self::collection_peer_id(self.peer_id, collection),
        )
    }

    /// Restore a collection's merged view snapshot at open without touching `sync_states`.
    pub fn import_view_snapshot(
        &mut self,
        collection: &str,
        snapshot: &[u8],
    ) -> Result<ImportAdmission, LiteError> {
        let result = self
            .state_mut(collection, |state| state.import_local(snapshot))?
            .map_err(|e| LiteError::crdt(&format!("snapshot import for '{collection}'"), e));
        let reconciled = self.reconcile_live_collection(collection);
        let admission = result?;
        reconciled?;
        super::lifecycle::warn_if_fully_trimmed(collection, "snapshot", &admission);
        Ok(admission)
    }

    /// Replay a persisted incremental update onto `states` at open without touching `sync_states`.
    pub fn import_view_local_tracked(
        &mut self,
        collection: &str,
        bytes: &[u8],
    ) -> Result<TrackedImport, LiteError> {
        let tracked = self.state_mut(collection, |state| {
            state.import_local_tracked(collection, bytes)
        })?;
        let changed_rows = tracked.changed_rows;
        let admission = match tracked.outcome {
            Ok(admission) => admission,
            Err(e) => {
                self.upkeep_after_failed_import(collection, &changed_rows);
                return Err(LiteError::crdt(
                    &format!("update import for '{collection}'"),
                    e,
                ));
            }
        };
        super::lifecycle::warn_if_fully_trimmed(collection, "update", &admission);
        self.sync_indexes(collection, changed_rows.iter().map(String::as_str))?;
        Ok(TrackedImport {
            admission,
            changed_rows,
        })
    }
}
