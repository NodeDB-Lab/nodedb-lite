// SPDX-License-Identifier: Apache-2.0

//! Thread-safe CoW cell and immutable published snapshots for CRDT state.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use loro::{LoroValue, VersionVector};
use nodedb_crdt::state::rekey::Rekeyed;
use nodedb_crdt::{CrdtError, CrdtState};

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::pinned_read::PinnedRead;

use super::local_resync::next_lamport;
use super::local_rows::{StoredNode, build_state};
use super::local_store::LocalCollectionState;
use super::types::CrdtEngine;

/// Single-writer / immutable-snapshot wrapper around one collection's state.
///
/// `CrdtState` is `Send + !Sync` due to `LoroDoc`'s internal `PhantomData<Cell<()>>`
/// and calibration `RefCell`. Wrapping committed states in `CrdtCell` makes them
/// `Send + Sync`. `LocalCollectionState` uses persistent structural sharing via
/// `imbl::OrdMap` and is directly `Send + Sync` with O(1) snapshots.
pub(crate) enum CrdtCell {
    Crdt(Mutex<CrdtState>),
    Local(Arc<LocalCollectionState>),
}

impl CrdtCell {
    /// Wrap an owned `CrdtState` in a thread-safe CoW cell.
    pub(crate) fn new(state: CrdtState) -> Self {
        Self::Crdt(Mutex::new(state))
    }

    /// Wrap an immutable `LocalCollectionState` in a thread-safe CoW cell.
    pub(crate) fn new_local(state: Arc<LocalCollectionState>) -> Self {
        Self::Local(state)
    }

    /// Borrow the inner `LocalCollectionState` when this cell is local-only.
    pub(crate) fn local(&self) -> Option<&Arc<LocalCollectionState>> {
        match self {
            Self::Local(state) => Some(state),
            Self::Crdt(_) => None,
        }
    }

    /// Run a closure with shared access to the inner `CrdtState`.
    ///
    /// Returns an error if called on a local-only cell.
    pub(crate) fn try_with_state<R>(
        &self,
        op: &str,
        f: impl FnOnce(&CrdtState) -> R,
    ) -> Result<R, LiteError> {
        match self {
            Self::Crdt(state) => {
                let guard = state.lock_or_recover();
                Ok(f(&guard))
            }
            Self::Local(_) => Err(history_unavailable_error(op)),
        }
    }

    /// Test helper: run a closure against a CRDT-backed cell.
    #[cfg(test)]
    pub(crate) fn with_state<R>(&self, f: impl FnOnce(&CrdtState) -> R) -> R {
        match self {
            Self::Crdt(state) => {
                let guard = state.lock_or_recover();
                f(&guard)
            }
            Self::Local(_) => panic!("with_state called on a local-only CrdtCell"),
        }
    }

    /// Read a single scalar or container field from a row.
    pub(crate) fn read_field(
        &self,
        collection: &str,
        doc_id: &str,
        field: &str,
    ) -> Option<LoroValue> {
        match self {
            Self::Crdt(state) => state
                .lock_or_recover()
                .read_field(collection, doc_id, field),
            Self::Local(local) => local.read_field(doc_id, field),
        }
    }

    /// Read a row's shallow value.
    pub(crate) fn read_row(&self, collection: &str, doc_id: &str) -> Option<LoroValue> {
        match self {
            Self::Crdt(state) => state.lock_or_recover().read_row(collection, doc_id),
            Self::Local(local) => local.read_row(doc_id),
        }
    }

    /// Read a row with nested containers materialized.
    pub(crate) fn read_row_deep(&self, collection: &str, doc_id: &str) -> Option<LoroValue> {
        match self {
            Self::Crdt(state) => state.lock_or_recover().read_row_deep(collection, doc_id),
            Self::Local(local) => local.read_row_deep(doc_id),
        }
    }

    /// Read all documents in `collection` with nested containers materialized.
    pub(crate) fn scan_documents(&self, collection: &str) -> Vec<(String, LoroValue)> {
        match self {
            Self::Crdt(state) => {
                let state = state.lock_or_recover();
                state
                    .row_ids(collection)
                    .into_iter()
                    .filter_map(|id| state.read_row_deep(collection, &id).map(|row| (id, row)))
                    .collect()
            }
            Self::Local(local) => local.scan_documents(),
        }
    }

    /// Return whether `doc_id` exists in `collection`.
    pub(crate) fn row_exists(&self, collection: &str, doc_id: &str) -> bool {
        match self {
            Self::Crdt(state) => state.lock_or_recover().row_exists(collection, doc_id),
            Self::Local(local) => local.row_exists(doc_id),
        }
    }

    /// Return all document IDs currently in `collection`.
    pub(crate) fn row_ids(&self, collection: &str) -> Vec<String> {
        match self {
            Self::Crdt(state) => state.lock_or_recover().row_ids(collection),
            Self::Local(local) => local.row_ids(),
        }
    }

    /// Extract stored rows and the next Lamport floor for mode conversion.
    pub(crate) fn extract_rows_and_lamport(
        &self,
        collection: &str,
    ) -> Result<(Vec<(String, StoredNode)>, u32), LiteError> {
        match self {
            Self::Crdt(state) => {
                let guard = state.lock_or_recover();
                let stored = CrdtEngine::stored_rows(collection, &guard)?;
                let floor = next_lamport(collection, &guard)?;
                Ok((stored, floor))
            }
            Self::Local(local) => Ok((local.stored_rows(), 0)),
        }
    }

    /// Read one document at a historical Loro `VersionVector`.
    pub(crate) fn read_at_version(
        &self,
        collection: &str,
        doc_id: &str,
        version: &VersionVector,
    ) -> Result<Option<LoroValue>, CrdtError> {
        match self {
            Self::Crdt(state) => state
                .lock_or_recover()
                .read_at_version(collection, doc_id, version),
            Self::Local(_) => Err(CrdtError::Loro(
                "version history unavailable in local-only mode".into(),
            )),
        }
    }

    /// Export incremental Loro updates since `from_version`.
    pub(crate) fn export_updates_since(
        &self,
        from_version: &VersionVector,
    ) -> Result<Vec<u8>, CrdtError> {
        match self {
            Self::Crdt(state) => state.lock_or_recover().export_updates_since(from_version),
            Self::Local(_) => Err(CrdtError::Loro(
                "version history unavailable in local-only mode".into(),
            )),
        }
    }

    /// Export a full Loro snapshot of this collection.
    pub(crate) fn export_snapshot_for(
        &self,
        collection: &str,
        peer_id: u64,
    ) -> Result<Vec<u8>, LiteError> {
        match self {
            Self::Crdt(state) => state
                .lock_or_recover()
                .export_snapshot()
                .map_err(|e| LiteError::crdt(&format!("snapshot export for '{collection}'"), e)),
            Self::Local(local) => {
                let rows = local.stored_rows();
                let state = build_state(peer_id, collection, &rows)?;
                state
                    .export_snapshot()
                    .map_err(|e| LiteError::crdt(&format!("snapshot export for '{collection}'"), e))
            }
        }
    }

    /// Current oplog version vector of this collection's state.
    pub(crate) fn oplog_version_vector(&self) -> VersionVector {
        match self {
            Self::Crdt(state) => state.lock_or_recover().oplog_version_vector(),
            Self::Local(_) => VersionVector::default(),
        }
    }

    /// Next operation counter this collection's local peer will author.
    pub(crate) fn local_op_counter(&self) -> i32 {
        match self {
            Self::Crdt(state) => state.lock_or_recover().local_op_counter(),
            Self::Local(local) => i32::try_from(local.len()).unwrap_or(i32::MAX),
        }
    }

    /// Estimated heap usage of this collection's state.
    pub(crate) fn estimated_memory_bytes(&self) -> usize {
        match self {
            Self::Crdt(state) => state.lock_or_recover().estimated_memory_bytes(),
            Self::Local(local) => local.byte_size(),
        }
    }

    /// Derived Loro peer ID of this collection's document.
    pub(crate) fn peer_id(&self) -> u64 {
        match self {
            Self::Crdt(state) => state.lock_or_recover().peer_id(),
            Self::Local(_) => 0,
        }
    }

    /// Re-author this collection's contents into a fresh state under `new_peer_id`.
    pub(crate) fn rekey(&self, collection: &str, new_peer_id: u64) -> Result<Rekeyed, CrdtError> {
        match self {
            Self::Crdt(state) => state.lock_or_recover().rekey(collection, new_peer_id),
            Self::Local(_) => Err(CrdtError::Loro(
                "cannot rekey local-only state as Loro".into(),
            )),
        }
    }

    /// Fork an isolated `CrdtState` suitable for copy-on-write mutation.
    pub(crate) fn fork_for_write(&self) -> Result<CrdtState, CrdtError> {
        match self {
            Self::Crdt(state) => state.lock_or_recover().fork_for_write(),
            Self::Local(_) => Err(CrdtError::Loro(
                "cannot fork local-only state as Loro".into(),
            )),
        }
    }
}

/// Immutable point-in-time directory of all committed CRDT collection states.
#[derive(Default)]
pub(crate) struct CrdtPublished {
    pub(crate) states: BTreeMap<String, Arc<CrdtCell>>,
    pub(crate) registered: BTreeSet<String>,
    pub(super) local_only: bool,
}

impl CrdtPublished {
    pub(super) fn new(
        states: BTreeMap<String, Arc<CrdtCell>>,
        registered: BTreeSet<String>,
        local_only: bool,
    ) -> Self {
        Self {
            states,
            registered,
            local_only,
        }
    }

    /// Refuse version-history operations when local-only mode was active at capture.
    pub(crate) fn check_history_available(&self, op: &str) -> Result<(), LiteError> {
        if self.local_only {
            return Err(history_unavailable_error(op));
        }
        Ok(())
    }

    /// Look up one collection's frozen `Arc<CrdtCell>`.
    pub(crate) fn state(&self, collection: &str) -> Option<&Arc<CrdtCell>> {
        self.states.get(collection)
    }

    /// Read a single field from a row.
    #[cfg(test)]
    pub(crate) fn read_field(
        &self,
        collection: &str,
        doc_id: &str,
        field: &str,
    ) -> Option<LoroValue> {
        self.states
            .get(collection)?
            .read_field(collection, doc_id, field)
    }

    /// Read a document's shallow value.
    pub(crate) fn read(&self, collection: &str, doc_id: &str) -> Option<LoroValue> {
        self.states.get(collection)?.read_row(collection, doc_id)
    }

    /// Read a document with nested containers materialized.
    pub(crate) fn read_document(&self, collection: &str, doc_id: &str) -> Option<LoroValue> {
        self.states
            .get(collection)?
            .read_row_deep(collection, doc_id)
    }

    /// Read every document in `collection` with nested containers materialized.
    pub(crate) fn scan_documents(&self, collection: &str) -> Vec<(String, LoroValue)> {
        self.states
            .get(collection)
            .map(|cell| cell.scan_documents(collection))
            .unwrap_or_default()
    }

    /// Check if a document exists in `collection`.
    #[cfg(test)]
    pub(crate) fn exists(&self, collection: &str, doc_id: &str) -> bool {
        self.states
            .get(collection)
            .is_some_and(|cell| cell.row_exists(collection, doc_id))
    }

    /// List all document IDs in `collection`.
    pub(crate) fn list_ids(&self, collection: &str) -> Vec<String> {
        self.states
            .get(collection)
            .map(|cell| cell.row_ids(collection))
            .unwrap_or_default()
    }

    /// List all known collection names in deterministic order.
    pub(crate) fn collection_names(&self) -> Vec<String> {
        let mut names: BTreeSet<String> = self.states.keys().cloned().collect();
        names.extend(self.registered.iter().cloned());
        names.into_iter().collect()
    }

    /// Return whether `collection` exists in either state or registration metadata.
    pub(crate) fn has_collection(&self, collection: &str) -> bool {
        self.states.contains_key(collection) || self.registered.contains(collection)
    }

    /// Export a full Loro state snapshot for `collection`, or empty when absent.
    #[cfg(test)]
    pub(crate) fn export_snapshot(&self, collection: &str) -> Result<Vec<u8>, LiteError> {
        let Some(cell) = self.states.get(collection) else {
            return Ok(Vec::new());
        };
        cell.export_snapshot_for(collection, 0)
    }

    /// Export incremental updates since `from_version`, or empty when absent.
    pub(crate) fn export_delta_from(
        &self,
        collection: &str,
        from_version: &VersionVector,
    ) -> Result<Vec<u8>, LiteError> {
        self.check_history_available("ExportDelta")?;
        let Some(cell) = self.states.get(collection) else {
            return Ok(Vec::new());
        };
        cell.export_updates_since(from_version)
            .map_err(|e| LiteError::crdt(&format!("export_delta_from '{collection}'"), e))
    }

    /// Read a document's state at `version`, failing if history is disabled or collection is missing.
    pub(crate) fn read_at_version(
        &self,
        collection: &str,
        doc_id: &str,
        version: &VersionVector,
    ) -> Result<Option<LoroValue>, LiteError> {
        self.check_history_available("ReadAtVersion")?;
        let cell = self
            .states
            .get(collection)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("ReadAtVersion: CRDT collection '{collection}' does not exist"),
            })?;
        cell.read_at_version(collection, doc_id, version)
            .map_err(|e| LiteError::crdt("ReadAtVersion", e))
    }

    /// Export merged oplog version vector across all collections as hex-keyed counters.
    pub(crate) fn export_vector_clock(&self) -> HashMap<String, u64> {
        export_vector_clock_from_states(&self.states)
    }
}

pub(super) fn history_unavailable_error(op: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!(
            "{op} reads CRDT version history, and local-only mode keeps none. \
             Open the database with sync_enabled = true to keep history"
        ),
    }
}

pub(super) fn export_vector_clock_from_states(
    states: &BTreeMap<String, Arc<CrdtCell>>,
) -> HashMap<String, u64> {
    let mut clock = HashMap::new();
    for cell in states.values() {
        if cell.local().is_some() {
            continue;
        }
        for (peer, counter) in cell.oplog_version_vector().iter() {
            let entry = clock.entry(format!("{peer:016x}")).or_insert(0);
            *entry = (*entry).max(*counter as u64);
        }
    }
    clock
}

fn snapshot_from_engine(crdt: &Arc<Mutex<CrdtEngine>>) -> Result<Arc<CrdtPublished>, LiteError> {
    let guard = crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    Ok(guard.published_snapshot())
}

/// Obtain a consistent `CrdtPublished` view for cross-collection or catalog reads.
///
/// Inside a snapshot scope, validates the pin is still active and returns its
/// captured CRDT directory without locking `CrdtEngine`. Outside a scope (or when
/// the pin was captured without a wired `CrdtEngine`), clones the latest
/// `Arc<CrdtPublished>` and releases `Mutex<CrdtEngine>` immediately.
pub(crate) fn crdt_view(crdt: &Arc<Mutex<CrdtEngine>>) -> Result<Arc<CrdtPublished>, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    crdt_view_with_pin(scoped.as_deref(), crdt, None)
}

/// Obtain a `CrdtPublished` view for reads targeting `collection`.
///
/// Enforces `pin.check_collection(collection)` when a snapshot scope is active so
/// structural operations (`compact_history`, `compact_at_version`,
/// `forget_collection`, `rotate_peer_id`, `DROP`/`ALTER`) fail with
/// `SnapshotInvalidated`.
pub(crate) fn crdt_view_for_collection(
    crdt: &Arc<Mutex<CrdtEngine>>,
    collection: &str,
) -> Result<Arc<CrdtPublished>, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    crdt_view_with_pin(scoped.as_deref(), crdt, Some(collection))
}

/// Resolve a `CrdtPublished` view directly against an optional explicit pin,
/// checking collection epoch if `collection` is `Some`.
pub(crate) fn crdt_view_with_pin(
    pin: Option<&PinnedRead>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    collection: Option<&str>,
) -> Result<Arc<CrdtPublished>, LiteError> {
    if let Some(pin) = pin {
        match collection {
            Some(name) => pin.check_collection(name)?,
            None => pin.check_active()?,
        }
        if let Some(published) = pin.crdt() {
            return Ok(Arc::clone(published));
        }
    }
    snapshot_from_engine(crdt)
}
