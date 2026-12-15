// SPDX-License-Identifier: BUSL-1.1

//! Serialization of pending deltas and storage-key construction.

use std::sync::atomic::Ordering;

use super::types::{
    CrdtEngine, DELTA_KEY_PREFIX, PendingDelta, SNAPSHOT_KEY, STATE_DELTA_KEY, SYNC_SNAPSHOT_KEY,
    SYNC_STATE_DELTA_KEY, VCLOCK_KEY,
};

impl CrdtEngine {
    // ─── Persistence Helpers ─────────────────────────────────────────

    /// Serialize pending deltas to bytes for StorageEngine persistence.
    pub fn serialize_pending_deltas(&self) -> Result<Vec<u8>, crate::error::LiteError> {
        zerompk::to_msgpack_vec(&self.pending_deltas).map_err(|e| {
            crate::error::LiteError::Serialization {
                detail: format!("pending deltas: {e}"),
            }
        })
    }

    /// Restore pending deltas from bytes (cold start).
    /// Invalid encoding or an exhausted mutation counter returns corruption without modifying memory.
    pub fn restore_pending_deltas(&mut self, bytes: &[u8]) -> Result<(), crate::error::LiteError> {
        let deltas = zerompk::from_msgpack::<Vec<PendingDelta>>(bytes).map_err(|error| {
            crate::error::LiteError::Corrupted {
                detail: format!(
                    "legacy CRDT queue 'crdt:pending_deltas' failed to decode: {error}. Preserve the blob and recover it before reopening"
                ),
            }
        })?;
        let max_id = deltas
            .iter()
            .map(|delta| delta.mutation_id)
            .max()
            .unwrap_or(0);
        let next_id = restored_next_mutation_id(max_id)?;
        // Apply only after decoding and counter checks complete.
        self.next_mutation_id.store(next_id, Ordering::Relaxed);
        self.pending_max_mutation_id = max_id;
        self.retired_deltas.clear();
        // Every legacy entry needs its own incremental record before the blob can retire.
        self.unpersisted_deltas.clear();
        for delta in &deltas {
            self.mark_delta_unpersisted(delta.mutation_id);
        }
        self.pending_delta_bytes = deltas.iter().fold(0usize, |bytes, delta| {
            bytes.saturating_add(delta.delta_bytes.len())
        });
        self.pending_deltas = deltas;
        Ok(())
    }

    /// Serialize a single pending delta to bytes (for append-only persistence).
    pub fn serialize_delta(delta: &PendingDelta) -> Result<Vec<u8>, crate::error::LiteError> {
        zerompk::to_msgpack_vec(delta).map_err(|e| crate::error::LiteError::Serialization {
            detail: format!("pending delta: {e}"),
        })
    }

    /// Build the KV key for a single pending delta: `delta:{mutation_id:016x}`.
    /// Zero-padded hex ensures lexicographic ordering matches numeric ordering.
    pub fn delta_storage_key(mutation_id: u64) -> Vec<u8> {
        format!("delta:{mutation_id:016x}").into_bytes()
    }

    /// Restore pending deltas from individual KV entries (append-only format).
    ///
    /// Each entry is stored under `Namespace::Crdt` with key `delta:{mutation_id:016x}`.
    /// Falls back to legacy bulk restore if no individual entries found.
    ///
    /// A queued delta is a local mutation no Origin has acknowledged yet, so an
    /// entry that will not decode is unrecoverable data, not noise to step
    /// over. `allow_discard` reflects the caller's corruption policy: when it
    /// is false the undecodable entry is reported and every entry is left in
    /// storage untouched.
    pub fn restore_pending_deltas_incremental(
        &mut self,
        entries: &[(Vec<u8>, Vec<u8>)],
        allow_discard: bool,
    ) -> Result<(), crate::error::LiteError> {
        let mut deltas = Vec::with_capacity(entries.len());
        for (_key, value) in entries {
            match zerompk::from_msgpack::<PendingDelta>(value) {
                Ok(delta) => deltas.push(delta),
                Err(e) => {
                    if !allow_discard {
                        return Err(crate::error::LiteError::Corrupted {
                            detail: format!(
                                "queued CRDT mutation failed to decode: {e}. It carries a local \
                                 write that has not reached Origin, and has been left in place."
                            ),
                        });
                    }
                    tracing::warn!(error = %e, "skipping corrupted pending delta entry");
                }
            }
        }
        // Sort by mutation_id to ensure ordering.
        deltas.sort_by_key(|d| d.mutation_id);

        let max_id = deltas.last().map_or(0, |delta| delta.mutation_id);
        let next_id = restored_next_mutation_id(max_id)?;
        self.pending_max_mutation_id = max_id;
        if max_id != 0 {
            self.next_mutation_id.store(next_id, Ordering::Relaxed);
        }
        self.retired_deltas.clear();
        // Every one of these was just read from its own key, so the stored
        // form matches by construction.
        self.unpersisted_deltas.clear();
        self.pending_delta_bytes = deltas.iter().fold(0usize, |bytes, delta| {
            bytes.saturating_add(delta.delta_bytes.len())
        });
        self.pending_deltas = deltas;
        self.delta_storage_reconciled = true;
        Ok(())
    }

    /// Key for storing one collection's Loro snapshot in `StorageEngine`:
    /// `loro_snapshot:<collection>`.
    pub fn snapshot_key_for(collection: &str) -> Vec<u8> {
        let mut key = Vec::with_capacity(SNAPSHOT_KEY.len() + collection.len());
        key.extend_from_slice(SNAPSHOT_KEY);
        key.extend_from_slice(collection.as_bytes());
        key
    }

    /// Prefix shared by every per-collection snapshot key, for prefix scans.
    pub fn snapshot_key_prefix() -> &'static [u8] {
        SNAPSHOT_KEY
    }

    /// Key for one incremental update on top of a collection's snapshot:
    /// `loro_delta:<collection>:<seq:016x>`.
    ///
    /// Zero-padded hex so lexicographic key order is replay order, which is
    /// what a prefix scan returns them in.
    pub fn state_delta_key_for(collection: &str, seq: u64) -> Vec<u8> {
        let mut key = Vec::with_capacity(STATE_DELTA_KEY.len() + collection.len() + 17);
        key.extend_from_slice(STATE_DELTA_KEY);
        key.extend_from_slice(collection.as_bytes());
        key.extend_from_slice(format!(":{seq:016x}").as_bytes());
        key
    }

    /// Prefix shared by every state-update key, for prefix scans.
    pub fn state_delta_key_prefix() -> &'static [u8] {
        STATE_DELTA_KEY
    }

    /// Recover `(collection, seq)` from a key produced by
    /// [`Self::state_delta_key_for`].
    ///
    /// Returns `None` for keys that do not carry the prefix, whose collection
    /// is not UTF-8, or whose sequence does not parse — such an entry cannot be
    /// routed or ordered, so the caller must skip it rather than guess.
    pub fn state_delta_from_key(key: &[u8]) -> Option<(&str, u64)> {
        let suffix = std::str::from_utf8(key.strip_prefix(STATE_DELTA_KEY)?).ok()?;
        let (collection, seq) = suffix.rsplit_once(':')?;
        if collection.is_empty() {
            return None;
        }
        Some((collection, u64::from_str_radix(seq, 16).ok()?))
    }

    /// Recover the collection name from a snapshot key produced by
    /// [`Self::snapshot_key_for`].
    ///
    /// Returns `None` for keys that do not carry the prefix or whose suffix is
    /// not UTF-8 — such an entry cannot be routed to a document, so the caller
    /// must skip it rather than guess a collection.
    pub fn collection_from_snapshot_key(key: &[u8]) -> Option<&str> {
        let suffix = key.strip_prefix(SNAPSHOT_KEY)?;
        std::str::from_utf8(suffix).ok().filter(|s| !s.is_empty())
    }

    /// Key for storing one collection's sync-authoring Loro snapshot:
    /// `sync_snapshot:<collection>`.
    pub fn sync_snapshot_key_for(collection: &str) -> Vec<u8> {
        let mut key = Vec::with_capacity(SYNC_SNAPSHOT_KEY.len() + collection.len());
        key.extend_from_slice(SYNC_SNAPSHOT_KEY);
        key.extend_from_slice(collection.as_bytes());
        key
    }

    /// Prefix shared by every sync-authoring snapshot key.
    pub fn sync_snapshot_key_prefix() -> &'static [u8] {
        SYNC_SNAPSHOT_KEY
    }

    /// Key for one incremental update on top of a sync-authoring snapshot:
    /// `sync_delta:<collection>:<seq:016x>`.
    pub fn sync_state_delta_key_for(collection: &str, seq: u64) -> Vec<u8> {
        let mut key = Vec::with_capacity(SYNC_STATE_DELTA_KEY.len() + collection.len() + 17);
        key.extend_from_slice(SYNC_STATE_DELTA_KEY);
        key.extend_from_slice(collection.as_bytes());
        key.extend_from_slice(format!(":{seq:016x}").as_bytes());
        key
    }

    /// Prefix shared by every sync-authoring state-update key.
    pub fn sync_state_delta_key_prefix() -> &'static [u8] {
        SYNC_STATE_DELTA_KEY
    }

    /// Recover `(collection, seq)` from [`Self::sync_state_delta_key_for`].
    pub fn sync_state_delta_from_key(key: &[u8]) -> Option<(&str, u64)> {
        let suffix = std::str::from_utf8(key.strip_prefix(SYNC_STATE_DELTA_KEY)?).ok()?;
        let (collection, seq) = suffix.rsplit_once(':')?;
        if collection.is_empty() {
            return None;
        }
        Some((collection, u64::from_str_radix(seq, 16).ok()?))
    }

    /// Recover the collection name from [`Self::sync_snapshot_key_for`].
    pub fn collection_from_sync_snapshot_key(key: &[u8]) -> Option<&str> {
        let suffix = key.strip_prefix(SYNC_SNAPSHOT_KEY)?;
        std::str::from_utf8(suffix).ok().filter(|s| !s.is_empty())
    }

    /// Key for storing pending deltas in `StorageEngine`.
    pub fn delta_key() -> &'static [u8] {
        DELTA_KEY_PREFIX
    }

    /// Key for storing the vector clock in `StorageEngine`.
    pub fn vclock_key() -> &'static [u8] {
        VCLOCK_KEY
    }
}

fn restored_next_mutation_id(max_id: u64) -> Result<u64, crate::error::LiteError> {
    max_id.checked_add(1).ok_or_else(|| crate::error::LiteError::Corrupted {
        detail: format!(
            "saved CRDT mutation ID {max_id} exhausts the mutation counter. Preserve the queue and recover it before reopening"
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::CrdtEngine;
    use loro::LoroValue;

    #[test]
    fn pending_deltas_persistence() {
        let mut engine = CrdtEngine::new(1).unwrap();
        engine
            .upsert("a", "1", &[("x", LoroValue::I64(1))])
            .unwrap();
        engine
            .upsert("b", "2", &[("y", LoroValue::I64(2))])
            .unwrap();

        let bytes = engine.serialize_pending_deltas().unwrap();
        assert!(!bytes.is_empty());

        let mut engine2 = CrdtEngine::new(1).unwrap();
        engine2.restore_pending_deltas(&bytes).unwrap();
        assert_eq!(engine2.pending_count(), 2);
        // Mutation ID counter should be advanced past restored deltas.
        let mid = engine2
            .upsert("c", "3", &[("z", LoroValue::I64(3))])
            .unwrap();
        assert!(mid > 2);
    }
}

#[cfg(test)]
#[path = "pending_restore_tests.rs"]
mod restore_tests;
