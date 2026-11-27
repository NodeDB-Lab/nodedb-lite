// SPDX-License-Identifier: BUSL-1.1

//! Engine construction, per-collection state access, snapshot import/export,
//! and history compaction.

use std::collections::HashMap;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicU64;

use nodedb_crdt::{CrdtState, ImportAdmission};

use crate::error::LiteError;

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
    fn upkeep_after_failed_import(&mut self, collection: &str, changed_rows: &BTreeSet<String>) {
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
            live_ids: BTreeMap::new(),
            live_id_bytes: 0,
            next_mutation_id: AtomicU64::new(1),
            pending_deltas: Vec::new(),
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
            state_epochs: HashMap::new(),
            delta_writes: 0,
            snapshot_exports: AtomicU64::new(0),
            indexes: None,
            local_only: false,
            local_dirty: HashMap::new(),
            local_revision: 0,
            local_marked: std::collections::HashSet::new(),
            local_rebuilt_ops: HashMap::new(),
        })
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

    /// Get this collection's document, creating an empty one if absent.
    pub(in crate::engine::crdt) fn state_mut(
        &mut self,
        collection: &str,
    ) -> Result<&mut CrdtState, LiteError> {
        self.check_preparation_lease(collection)?;
        let peer_id = Self::collection_peer_id(self.peer_id, collection);
        match self.states.entry(collection.to_string()) {
            Entry::Occupied(e) => Ok(e.into_mut()),
            Entry::Vacant(e) => {
                let state = CrdtState::new(peer_id).map_err(|err| {
                    LiteError::crdt(&format!("creating CrdtState for '{collection}'"), err)
                })?;
                Ok(e.insert(state))
            }
        }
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
        let tracked = self.state_mut(collection)?.import_tracked(collection, data);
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
        let result = self
            .state_mut(collection)?
            .import_local(snapshot)
            .map_err(|e| LiteError::crdt(&format!("snapshot import for '{collection}'"), e));
        let reconciled = self.reconcile_live_collection(collection);
        let admission = result?;
        reconciled?;
        warn_if_fully_trimmed(collection, "snapshot", &admission);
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
        let tracked = self
            .state_mut(collection)?
            .import_local_tracked(collection, bytes);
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
        warn_if_fully_trimmed(collection, "update", &admission);
        self.sync_indexes(collection, changed_rows.iter().map(String::as_str))?;
        Ok(TrackedImport {
            admission,
            changed_rows,
        })
    }

    /// Export a full Loro state snapshot for one collection.
    ///
    /// Returns an empty vector when the collection has no document yet.
    pub fn export_snapshot(&self, collection: &str) -> Result<Vec<u8>, LiteError> {
        let Some(state) = self.states.get(collection) else {
            return Ok(Vec::new());
        };
        self.export_one(collection, state)
    }

    /// Export every collection's snapshot as `(collection, snapshot_bytes)`,
    /// in deterministic collection order.
    pub fn export_all_snapshots(&self) -> Result<Vec<(String, Vec<u8>)>, LiteError> {
        let mut out = Vec::with_capacity(self.states.len());
        for (collection, state) in &self.states {
            let bytes = self.export_one(collection, state)?;
            out.push((collection.clone(), bytes));
        }
        Ok(out)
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
    pub(crate) fn state(&self, collection: &str) -> Option<&CrdtState> {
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
        let Some(state) = self.states.get(collection) else {
            return Ok(Vec::new());
        };
        state
            .export_updates_since(from_version)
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
        let Some(state) = self.states.get_mut(collection) else {
            return Ok(());
        };
        state
            .compact_at_version(version)
            .map_err(|e| LiteError::crdt(&format!("compact_at_version '{collection}'"), e))?;
        // See `compact_history`: the frontier is unchanged but the exported
        // bytes are not, so the collection must be re-persisted — as a fresh
        // checkpoint, since the updates on top of the old base no longer
        // describe this document.
        self.flushed_versions.remove(collection);
        self.checkpoint_bytes.remove(collection);
        self.delta_bytes.remove(collection);
        self.advance_state_epoch(collection);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::CrdtEngine;
    use crate::engine::crdt::engine::test_support::{crdt_memory, publish};
    use crate::error::LiteError;
    use loro::LoroValue;

    #[test]
    fn create_engine() {
        let engine = CrdtEngine::new(1).unwrap();
        assert_eq!(engine.peer_id(), 1);
        assert_eq!(engine.pending_count(), 0);
    }

    #[test]
    fn snapshot_and_restore() {
        let mut engine1 = CrdtEngine::new(1).unwrap();
        engine1
            .upsert(
                "docs",
                "d1",
                &[("title", LoroValue::String("Hello".into()))],
            )
            .unwrap();
        engine1
            .upsert(
                "docs",
                "d2",
                &[("title", LoroValue::String("World".into()))],
            )
            .unwrap();

        let snapshot = engine1.export_snapshot("docs").unwrap();
        assert!(!snapshot.is_empty());

        let engine2 = CrdtEngine::from_snapshot(2, "docs", &snapshot).unwrap();
        assert!(engine2.exists("docs", "d1"));
        assert!(engine2.exists("docs", "d2"));
    }

    #[test]
    fn import_remote_deltas() {
        let mut engine1 = CrdtEngine::new(1).unwrap();
        engine1
            .upsert("items", "i1", &[("val", LoroValue::I64(42))])
            .unwrap();

        // Export engine1's state as a snapshot and import into engine2.
        let snapshot = engine1.export_snapshot("items").unwrap();
        let mut engine2 = CrdtEngine::new(2).unwrap();
        let unit = engine2
            .prepare_remote_import("items", &snapshot, crdt_memory())
            .unwrap();
        assert!(
            unit.changed_ids().eq(["i1"]),
            "the import must report the row it created"
        );
        assert!(
            !engine2.exists("items", "i1"),
            "the fork leaves the row unpublished"
        );
        assert_eq!(engine2.pending_count(), 0, "a remote import queues nothing");
        publish(&mut engine2, unit);

        assert!(engine2.exists("items", "i1"));
        assert_eq!(engine2.pending_count(), 0);
    }

    #[test]
    fn restoring_a_row_absent_at_the_version_is_an_undefined_object() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine
            .upsert("notes", "a", &[("v", LoroValue::I64(1))])
            .unwrap();
        let pending_before = engine.pending_count();

        let err = engine
            .restore_to_version("notes", "a", &loro::VersionVector::default())
            .unwrap_err();

        assert!(matches!(err, LiteError::UndefinedObject { .. }), "{err:?}");
        assert_eq!(
            nodedb_types::error::NodeDbError::from(err).code(),
            nodedb_types::error::ErrorCode::UNDEFINED_OBJECT
        );
        assert_eq!(engine.pending_count(), pending_before);
    }

    #[test]
    fn a_restore_joins_the_sync_queue() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine
            .upsert("notes", "a", &[("v", LoroValue::I64(1))])
            .unwrap();
        let version = engine.state("notes").unwrap().oplog_version_vector();
        engine
            .upsert("notes", "a", &[("v", LoroValue::I64(2))])
            .unwrap();

        let delta = engine.restore_to_version("notes", "a", &version).unwrap();

        assert!(!delta.is_empty());
        assert_eq!(
            engine.read_field("notes", "a", "v"),
            Some(LoroValue::I64(1))
        );
        assert_eq!(engine.pending_count(), 3);
        let peer = nodedb_crdt::CrdtState::new(CrdtEngine::collection_peer_id(2, "notes")).unwrap();
        for pending in engine.pending_deltas() {
            peer.import(&pending.delta_bytes).unwrap();
        }
        assert_eq!(peer.read_field("notes", "a", "v"), Some(LoroValue::I64(1)));
    }

    #[test]
    fn restoring_in_an_absent_collection_is_an_undefined_object() {
        let mut engine = CrdtEngine::new(1).unwrap();
        let err = engine
            .restore_to_version("missing", "a", &loro::VersionVector::default())
            .unwrap_err();
        assert!(matches!(err, LiteError::UndefinedObject { .. }), "{err:?}");
        assert!(engine.state("missing").is_none());
    }
}
