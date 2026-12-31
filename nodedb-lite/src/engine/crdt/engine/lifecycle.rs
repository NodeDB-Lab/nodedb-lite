// SPDX-License-Identifier: BUSL-1.1

//! Engine construction, per-collection state access, snapshot import/export,
//! and history compaction.

use std::collections::HashMap;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, OnceLock};

use nodedb_crdt::{CrdtState, ImportAdmission};

use crate::error::LiteError;

use super::cell::{CrdtCell, CrdtPublished};
#[cfg(test)]
use super::rollback::Rollback;
use super::types::CrdtEngine;

/// What an import did to a collection.
pub struct TrackedImport {
    /// How much of the blob was new; see [`ImportAdmission`].
    pub admission: ImportAdmission,
    /// Ids of the rows whose applied state the import changed.
    pub changed_rows: BTreeSet<String>,
}

/// Warn when an import carried operations but contributed none of them.
///
/// Loro trims operations the importing document already knows, so a fully
/// trimmed import returns `Ok` while changing nothing. That is normal for an
/// idempotent resync of a replayed prefix, but it is also exactly what a
/// peer-id collision looks like when it silently discards a healthy client's
/// writes — so it must at least be visible.
pub(super) fn warn_if_fully_trimmed(collection: &str, kind: &str, admission: &ImportAdmission) {
    if admission.encoded_operations > 0 && admission.new_operations == 0 {
        tracing::warn!(
            collection,
            kind,
            encoded_operations = admission.encoded_operations,
            "CRDT import contributed no operations — every operation was already \
             known. Expected for an idempotent resync; otherwise it indicates a \
             peer-id collision silently discarding writes."
        );
    }
}

impl CrdtEngine {
    /// Bring indexes and live IDs in line with the rows a failed import
    /// still changed. The import error is the one the caller gets. An upkeep
    /// error here is a second fault on the same import, so it is logged with
    /// the collection it left stale.
    pub(super) fn upkeep_after_failed_import(
        &mut self,
        collection: &str,
        changed_rows: &BTreeSet<String>,
    ) {
        let synced = self.sync_indexes(collection, changed_rows.iter().map(String::as_str));
        let reconciled = self.reconcile_live_collection(collection);
        if let Err(error) = synced.and(reconciled) {
            tracing::error!(
                collection,
                %error,
                "index upkeep after a failed CRDT import did not complete; \
                 the collection's document indexes are stale until its next rebuild"
            );
        }
    }

    /// Create a new empty CRDT engine with the given peer ID.
    pub fn new(peer_id: u64) -> Result<Self, LiteError> {
        Ok(Self {
            peer_id,
            preparation_leases: HashMap::new(),
            persistence_revisions: HashMap::new(),
            states: BTreeMap::new(),
            sync_states: BTreeMap::new(),
            published: Arc::new(Mutex::new(Arc::new(CrdtPublished::default()))),
            snapshots: OnceLock::new(),
            live_ids: BTreeMap::new(),
            live_id_bytes: 0,
            live_id_collection_bytes: HashMap::new(),
            next_mutation_id: AtomicU64::new(1),
            pending_deltas: Vec::new(),
            pending_delta_bytes: 0,
            pending_remote_bases: HashMap::new(),
            delta_storage_reconciled: false,
            acked_versions: HashMap::new(),
            policies: nodedb_crdt::PolicyRegistry::new(),
            registered_collections: std::collections::HashSet::new(),
            unpersisted_deltas: HashMap::new(),
            retired_deltas: HashMap::new(),
            pending_max_mutation_id: 0,
            delta_revision: 0,
            flushed_versions: HashMap::new(),
            checkpoint_bytes: HashMap::new(),
            delta_bytes: HashMap::new(),
            next_delta_seq: HashMap::new(),
            sync_flushed_versions: HashMap::new(),
            sync_checkpoint_bytes: HashMap::new(),
            sync_delta_bytes: HashMap::new(),
            sync_next_delta_seq: HashMap::new(),
            sync_persistence_revisions: HashMap::new(),
            state_epochs: HashMap::new(),
            delta_writes: 0,
            snapshot_exports: AtomicU64::new(0),
            indexes: None,
            local_only: false,
            local_dirty: HashMap::new(),
            local_revision: 0,
            local_marked: std::collections::HashSet::new(),
            local_rebuilt_ops: HashMap::new(),
            auth_context: crate::auth::AuthContextSlot::new(),
            rls_policies: crate::auth::RlsPolicyRegistry::new(),
        })
    }

    /// Attach the shared session auth context and RLS policy registry evaluated
    /// during remote CRDT imports.
    pub(crate) fn set_rls(
        &mut self,
        auth_context: crate::auth::AuthContextSlot,
        rls_policies: crate::auth::RlsPolicyRegistry,
    ) {
        self.auth_context = auth_context;
        self.rls_policies = rls_policies;
    }

    /// Restore a single collection from a Loro snapshot (cold start).
    pub fn from_snapshot(
        peer_id: u64,
        collection: &str,
        snapshot: &[u8],
    ) -> Result<Self, LiteError> {
        let mut engine = Self::new(peer_id)?;
        engine.import_snapshot(collection, snapshot)?;
        Ok(engine)
    }

    /// Derive a collection's Loro peer ID from this device's base peer ID.
    ///
    /// Loro operation identity is `(peer_id, counter)` and every document
    /// counts its own counter from zero. Handing each collection's document
    /// the same peer ID verbatim therefore mints identical operation IDs for
    /// unrelated writes in different collections; anything that later merges
    /// two of those collections into one document sees the second operation as
    /// a replay of the first and silently drops a row.
    ///
    /// The derivation is a pure function of `(peer_id, collection)` so both
    /// ends of a sync session compute the same ID for the same collection.
    /// Zero is avoided because Loro reads it as "unset".
    pub(in crate::engine::crdt) fn collection_peer_id(peer_id: u64, collection: &str) -> u64 {
        const FNV_OFFSET_BASIS: u64 = 14695981039346656037;
        const FNV_PRIME: u64 = 1099511628211;

        let mut hash = FNV_OFFSET_BASIS;
        for byte in peer_id.to_le_bytes() {
            hash ^= byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        for byte in collection.as_bytes() {
            hash ^= *byte as u64;
            hash = hash.wrapping_mul(FNV_PRIME);
        }
        // Loro reserves the top bit of a peer ID, and 0 reads as "unset".
        let id = hash & ((1u64 << 63) - 1);
        if id == 0 { 1 } else { id }
    }

    /// Mutate `collection`'s document via CoW, creating an empty one if absent.
    ///
    /// Published `Arc<CrdtCell>`s are immutable to concurrent snapshot readers:
    /// if the existing cell is shared (`strong_count > 1`), this forks an
    /// isolated `CrdtState`, runs `f` on it, installs a fresh `Arc<CrdtCell>`,
    /// and updates `published`.
    pub(in crate::engine::crdt) fn state_mut<R>(
        &mut self,
        collection: &str,
        f: impl FnOnce(&CrdtState) -> R,
    ) -> Result<R, LiteError> {
        self.check_preparation_lease(collection)?;
        let out = match self.states.get(collection) {
            Some(cell) if cell.local().is_some() => {
                return Err(super::cell::history_unavailable_error("CrdtState"));
            }
            Some(cell) if Arc::strong_count(cell) > 1 => {
                let forked = cell
                    .fork_for_write()
                    .map_err(|err| LiteError::crdt(&format!("CoW fork for '{collection}'"), err))?;
                let out = f(&forked);
                self.states
                    .insert(collection.to_string(), Arc::new(CrdtCell::new(forked)));
                out
            }
            Some(cell) => cell.try_with_state("CrdtState", f)?,
            None => {
                let peer_id = if self.local_only {
                    Self::collection_peer_id(self.peer_id, collection)
                } else {
                    Self::local_only_peer_id(self.peer_id, collection)
                };
                let state = CrdtState::new(peer_id).map_err(|err| {
                    LiteError::crdt(&format!("creating CrdtState for '{collection}'"), err)
                })?;
                let out = f(&state);
                self.states
                    .insert(collection.to_string(), Arc::new(CrdtCell::new(state)));
                out
            }
        };
        self.sync_published();
        Ok(out)
    }

    /// This device's base peer ID.
    pub fn peer_id(&self) -> u64 {
        self.peer_id
    }

    /// Import a remote update into the live document, in place.
    ///
    /// Test fixture only. A production remote import stages through
    /// [`Self::prepare_remote_import`]. Returns the [`ImportAdmission`] and
    /// the rows whose applied state the import changed. Derived indexes
    /// follow those rows.
    #[cfg(test)]
    pub fn import_remote(
        &mut self,
        collection: &str,
        data: &[u8],
    ) -> Result<TrackedImport, LiteError> {
        if !self.local_only {
            let sync_tracked =
                self.sync_state_mut(collection, |state| state.import_tracked(collection, data))?;
            if let Err(e) = sync_tracked.outcome {
                return Err(LiteError::crdt(
                    &format!("remote delta import for '{collection}'"),
                    e,
                ));
            }
        }
        let tracked = self.state_mut(collection, |state| state.import_tracked(collection, data))?;
        let changed_rows = tracked.changed_rows;
        let admission = match tracked.outcome {
            Ok(admission) => admission,
            Err(e) => {
                self.upkeep_after_failed_import(collection, &changed_rows);
                return Err(LiteError::crdt(
                    &format!("remote delta import for '{collection}'"),
                    e,
                ));
            }
        };
        warn_if_fully_trimmed(collection, "remote delta", &admission);
        self.sync_indexes(collection, changed_rows.iter().map(String::as_str))?;
        Ok(TrackedImport {
            admission,
            changed_rows,
        })
    }

    // ─── Snapshot & Persistence ──────────────────────────────────────

    /// Import a full Loro snapshot this device wrote itself — a collection
    /// restored from durable storage at cold start.
    ///
    /// Admitted as local. The size ceilings on
    /// [`Self::prepare_remote_import`] bound how much work an untrusted peer
    /// can cause; applied to a store's own
    /// snapshot they instead cap how large a document this device may reload
    /// after writing it, and the export side has no such bound. A store that
    /// grew past the ceiling by succeeding at writes would refuse to open, with
    /// no way to recover from inside the library — raising one limit only moves
    /// the wall to the next. Every structural check still runs: authenticated
    /// metadata, per-peer ranges that do not regress, pending dependencies.
    ///
    /// Peer snapshots do not come through here — sync routes them to
    /// [`Self::prepare_remote_import`], which stays capped.
    ///
    /// The admission is returned because Loro trims operations the document
    /// already has. A fully trimmed import succeeds and contributes nothing,
    /// which is also what a peer-id collision looks like.
    pub fn import_snapshot(
        &mut self,
        collection: &str,
        snapshot: &[u8],
    ) -> Result<ImportAdmission, LiteError> {
        let admission = self.import_view_snapshot(collection, snapshot)?;
        if !self.local_only {
            self.import_sync_snapshot(collection, snapshot)?;
        }
        Ok(admission)
    }

    /// Import an update this device persisted itself, in place, and report
    /// the rows it changed. Only the replay at cold open calls this, before
    /// any reader exists. A re-issued RESTORE stages through
    /// [`Self::prepare_local_import`].
    ///
    /// Admitted as local, like [`Self::import_snapshot`]. The changed rows let
    /// derived indexes follow an update written after their own checkpoint.
    pub fn import_local_tracked(
        &mut self,
        collection: &str,
        bytes: &[u8],
    ) -> Result<TrackedImport, LiteError> {
        let tracked = self.import_view_local_tracked(collection, bytes)?;
        if !self.local_only {
            self.import_sync_local(collection, bytes)?;
        }
        Ok(tracked)
    }

    /// Export a full Loro state snapshot for one collection.
    ///
    /// Returns an empty vector when the collection has no document yet.
    pub fn export_snapshot(&self, collection: &str) -> Result<Vec<u8>, LiteError> {
        let Some(cell) = self.states.get(collection) else {
            return Ok(Vec::new());
        };
        self.export_cell_snapshot(collection, cell)
    }

    /// Export every collection's snapshot as `(collection, snapshot_bytes)`,
    /// in deterministic collection order.
    pub fn export_all_snapshots(&self) -> Result<Vec<(String, Vec<u8>)>, LiteError> {
        let mut out = Vec::with_capacity(self.states.len());
        for (collection, cell) in &self.states {
            let bytes = self.export_cell_snapshot(collection, cell)?;
            out.push((collection.clone(), bytes));
        }
        Ok(out)
    }

    fn export_cell_snapshot(
        &self,
        collection: &str,
        cell: &CrdtCell,
    ) -> Result<Vec<u8>, LiteError> {
        self.snapshot_exports
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        cell.export_snapshot_for(
            collection,
            Self::collection_peer_id(self.peer_id, collection),
        )
    }

    /// Number of full snapshot exports performed since this engine was created.
    pub fn snapshot_export_count(&self) -> u64 {
        self.snapshot_exports
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub(in crate::engine::crdt) fn export_one(
        &self,
        collection: &str,
        state: &CrdtState,
    ) -> Result<Vec<u8>, LiteError> {
        self.snapshot_exports
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        state
            .export_snapshot()
            .map_err(|e| LiteError::crdt(&format!("snapshot export for '{collection}'"), e))
    }

    /// Read native version history inside the crate.
    /// Content mutations must use guarded engine methods.
    pub(crate) fn state(&self, collection: &str) -> Option<&Arc<CrdtCell>> {
        self.states.get(collection)
    }

    // ─── Version-History Operations ──────────────────────────────────

    /// Export a collection's oplog delta from a specific version to its
    /// current state.
    ///
    /// Returns the Loro update bytes that transform `from_version` into the
    /// current oplog state, or an empty vector when the collection has no
    /// document. Used by `ExportDelta`.
    pub fn export_delta_from(
        &self,
        collection: &str,
        from_version: &loro::VersionVector,
    ) -> Result<Vec<u8>, LiteError> {
        self.check_history_available("ExportDelta")?;
        let Some(cell) = self.states.get(collection) else {
            return Ok(Vec::new());
        };
        cell.export_updates_since(from_version)
            .map_err(|e| LiteError::crdt(&format!("export_delta_from '{collection}'"), e))
    }

    /// Restore one document to its state at `version` with a forward
    /// mutation, in place.
    ///
    /// Test fixture only. A production restore stages through
    /// [`Self::stage_restore_to_version`]. The delta joins the sync queue,
    /// and the row's derived indexes follow it. Returns the restore delta,
    /// or an empty vector when the live row already matches.
    #[cfg(test)]
    pub fn restore_to_version(
        &mut self,
        collection: &str,
        document_id: &str,
        version: &loro::VersionVector,
    ) -> Result<Vec<u8>, LiteError> {
        self.check_history_available("RestoreToVersion")?;
        if !self.states.contains_key(collection) {
            return Err(LiteError::from(nodedb_crdt::CrdtError::UnknownCollection(
                collection.to_string(),
            )));
        }
        let (delta, _) = self.with_delta_capture(
            collection,
            document_id,
            "restore to version",
            Rollback::Keep,
            |state| {
                state
                    .restore_to_version(collection, document_id, version)
                    .map_err(|e| LiteError::crdt("restore to version", e))
            },
        )?;
        Ok(delta)
    }

    /// Compact a collection's history at a specific version, discarding oplog
    /// entries before it.
    ///
    /// The current state and all versions after the target are preserved.
    /// Used by `CompactAtVersion`. A collection with no document is a no-op.
    pub fn compact_at_version(
        &mut self,
        collection: &str,
        version: &loro::VersionVector,
    ) -> Result<(), LiteError> {
        self.check_history_available("CompactAtVersion")?;
        self.check_preparation_lease(collection)?;
        let Some(cell) = self.states.get(collection) else {
            return Ok(());
        };
        let mut forked = cell
            .fork_for_write()
            .map_err(|e| LiteError::crdt(&format!("compact_at_version '{collection}'"), e))?;
        forked
            .compact_at_version(version)
            .map_err(|e| LiteError::crdt(&format!("compact_at_version '{collection}'"), e))?;
        if let Some(sync_cell) = self.sync_states.get(collection) {
            let mut sync_forked = sync_cell.fork_for_write().map_err(|e| {
                LiteError::crdt(&format!("compact_at_version sync '{collection}'"), e)
            })?;
            sync_forked.compact_at_version(version).map_err(|e| {
                LiteError::crdt(&format!("compact_at_version sync '{collection}'"), e)
            })?;
            self.sync_states
                .insert(collection.to_string(), Arc::new(CrdtCell::new(sync_forked)));
            self.clear_sync_persistence_marks(Some(collection));
        }
        self.states
            .insert(collection.to_string(), Arc::new(CrdtCell::new(forked)));
        // See `compact_history`: the frontier is unchanged but the exported
        // bytes are not, so the collection must be re-persisted — as a fresh
        // checkpoint, since the updates on top of the old base no longer
        // describe this document.
        self.flushed_versions.remove(collection);
        self.checkpoint_bytes.remove(collection);
        self.delta_bytes.remove(collection);
        self.advance_state_epoch(collection);
        self.sync_published();
        self.bump_structural_epoch(collection);
        Ok(())
    }
}

#[cfg(all(test, feature = "sql"))]
#[path = "lifecycle_tests.rs"]
mod tests;
