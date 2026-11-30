// SPDX-License-Identifier: Apache-2.0

//! Immutable CoW snapshots and read routing for per-collection graph CSR indices.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_mem::ScopedMemory;

use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::pinned_read::PinnedRead;
use crate::storage::publish_notes::PublishNotes;

/// Shared map of live per-collection CSR indices.
pub(crate) type CsrMap = Arc<Mutex<HashMap<String, Arc<CsrIndex>>>>;

/// Immutable directory of committed per-collection CSR indices for snapshot reads.
#[derive(Default)]
pub(crate) struct CsrPublished {
    collections: HashMap<String, Arc<CsrIndex>>,
}

impl CsrPublished {
    /// Capture an immutable view over `collections`.
    pub(crate) fn from_map(collections: &HashMap<String, Arc<CsrIndex>>) -> Self {
        Self {
            collections: collections.clone(),
        }
    }

    /// Look up one collection's frozen `Arc<CsrIndex>`.
    pub(crate) fn get(&self, collection: &str) -> Option<&Arc<CsrIndex>> {
        self.collections.get(collection)
    }

    /// Map of all published graph collections.
    pub(crate) fn collections(&self) -> &HashMap<String, Arc<CsrIndex>> {
        &self.collections
    }
}

/// Fork `live` into an isolated `CsrIndex`, preserving both edges and node labels.
pub(crate) fn fork_csr(live: &CsrIndex, memory: &ScopedMemory) -> Result<CsrIndex, LiteError> {
    let bytes = live.checkpoint_to_bytes()?;
    let mut forked = CsrIndex::from_checkpoint(&bytes, memory.clone())
        .map_err(|error| LiteError::Storage {
            detail: format!("fork graph CSR checkpoint: {error}"),
        })?
        .ok_or_else(|| LiteError::Storage {
            detail: "fork graph CSR checkpoint holds no CSR header".into(),
        })?;
    for (node, labels) in live.labeled_nodes() {
        for label in labels {
            let installed =
                forked
                    .add_node_label(node, label)
                    .map_err(|error| LiteError::Storage {
                        detail: format!("fork graph CSR label '{label}' on node '{node}': {error}"),
                    })?;
            if !installed {
                return Err(LiteError::Storage {
                    detail: format!(
                        "fork graph CSR failed to preserve label '{label}' on node '{node}'"
                    ),
                });
            }
        }
    }
    Ok(forked)
}

/// Borrow `&mut CsrIndex` from `slot` via CoW, returning any replaced shared `Arc`
/// so callers inside `at_publish` can defer dropping it outside the reader gate.
///
/// - Fast path: when `Arc::strong_count(slot) == 1`, mutates in place without copying.
/// - Fork path: when `Arc::strong_count(slot) > 1`, checkpoints and restores a fork
///   with all node labels preserved, installs it into `slot`, and returns the old `Arc`.
pub(crate) fn cow_csr_mut_replaced<'a>(
    slot: &'a mut Arc<CsrIndex>,
    memory: &ScopedMemory,
) -> Result<(&'a mut CsrIndex, Option<Arc<CsrIndex>>), LiteError> {
    let replaced = if Arc::strong_count(slot) > 1 {
        let forked = Arc::new(fork_csr(slot, memory)?);
        Some(std::mem::replace(slot, forked))
    } else {
        None
    };
    let csr = Arc::get_mut(slot).ok_or_else(|| LiteError::Internal {
        detail: "CSR CoW fork did not produce a unique reference".into(),
    })?;
    Ok((csr, replaced))
}

/// Borrow `&mut CsrIndex` from `slot` via CoW (fast in-place path when unshared).
pub(crate) fn cow_csr_mut<'a>(
    slot: &'a mut Arc<CsrIndex>,
    memory: &ScopedMemory,
) -> Result<&'a mut CsrIndex, LiteError> {
    cow_csr_mut_replaced(slot, memory).map(|(csr, _)| csr)
}

/// Replace `*published` with a fresh snapshot of `map` and return the superseded `Arc`.
pub(crate) fn publish_csr_map(
    published: &Arc<Mutex<Arc<CsrPublished>>>,
    map: &HashMap<String, Arc<CsrIndex>>,
) -> Arc<CsrPublished> {
    let next = Arc::new(CsrPublished::from_map(map));
    let mut guard = published.lock_or_recover();
    std::mem::replace(&mut *guard, next)
}

/// Run a synchronous CSR mutation while maintaining `published` consistency and
/// zero-copy in-place fast paths whenever no pin holds the published snapshot.
///
/// Lock order is strictly `csr_map` then `published`. `SnapshotCore::capture`
/// locks only `published`. Any superseded `Arc<CsrIndex>` or `Arc<CsrPublished>`
/// is queued in `notes` so deallocation happens outside locks and reader gates.
pub(crate) fn with_csr_write<R>(
    csr_map: &CsrMap,
    published: &Arc<Mutex<Arc<CsrPublished>>>,
    notes: &mut PublishNotes,
    touched: Option<&[&str]>,
    f: impl FnOnce(&mut HashMap<String, Arc<CsrIndex>>, &mut Vec<Arc<CsrIndex>>) -> R,
) -> R {
    let mut deferred = Vec::new();
    let result = {
        let mut map = csr_map.lock_or_recover();
        let mut pub_guard = published.lock_or_recover();
        if let Some(pub_inner) = Arc::get_mut(&mut *pub_guard) {
            // No open pin holds this `CsrPublished` Arc; detaching touched slots
            // lets `cow_csr_mut` mutate unpinned collections zero-copy unless a
            // concurrent reader currently holds an `Arc<CsrIndex>`.
            match touched {
                Some(names) => {
                    for &name in names {
                        pub_inner.collections.remove(name);
                    }
                }
                None => pub_inner.collections.clear(),
            }
        }
        let result = f(&mut map, &mut deferred);
        let next = CsrPublished::from_map(&map);
        if let Some(pub_inner) = Arc::get_mut(&mut *pub_guard) {
            *pub_inner = next;
        } else {
            let old_pub = std::mem::replace(&mut *pub_guard, Arc::new(next));
            notes.defer_drop(old_pub);
        }
        result
    };
    notes.defer_drop(deferred);
    result
}

/// Resolve one collection's `Arc<CsrIndex>` for reading.
///
/// Inside a snapshot scope, checks `pin.check_collection(collection)` and reads
/// from `pin.csr()` without locking `live`. Outside a scope (or when the pin
/// carries no wired `CsrPublished`), clones `Arc<CsrIndex>` and drops the lock.
pub(crate) fn csr_view_for_collection(
    live: &CsrMap,
    collection: &str,
) -> Result<Option<Arc<CsrIndex>>, LiteError> {
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    csr_view_for_collection_with_pin(scoped.as_deref(), live, collection)
}

/// Resolve one collection's `Arc<CsrIndex>` against an explicit optional `pin`.
pub(crate) fn csr_view_for_collection_with_pin(
    pin: Option<&PinnedRead>,
    live: &CsrMap,
    collection: &str,
) -> Result<Option<Arc<CsrIndex>>, LiteError> {
    if let Some(pin) = pin {
        pin.check_collection(collection)?;
        if let Some(published) = pin.csr() {
            return Ok(published.get(collection).cloned());
        }
    }
    let map = live.lock().map_err(|_| LiteError::LockPoisoned)?;
    Ok(map.get(collection).cloned())
}

/// Resolve the full collection directory for collection-less reads (`stats`,
/// node-based collection lookup, unlabeled `MATCH`).
pub(crate) fn csr_collections_view(
    live: &CsrMap,
) -> Result<HashMap<String, Arc<CsrIndex>>, LiteError> {
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
        pin.check_active()?;
        if let Some(published) = pin.csr() {
            return Ok(published.collections().clone());
        }
    }
    let map = live.lock().map_err(|_| LiteError::LockPoisoned)?;
    Ok(map.clone())
}
