//! Bitemporal history tracking for strict document collections.
//!
//! When a collection is created with `bitemporal=true` (`schema.bitemporal`),
//! every mutation (insert, update, delete) writes a versioned row to the
//! `Namespace::StrictHistory` table.
//!
//! History key layout:
//!   `{collection}:{system_from_8be}:{pk_bytes}`
//!
//! History value layout:
//!   `{tuple_bytes}{system_to_8be}`
//!
//! `system_from` and `system_to` are system-time ordinals in nanoseconds.
//! Slot 0 of every bitemporal tuple holds the version's `system_from`.
//! A `system_to` of `i64::MAX` marks a birth record of a current row.
//! Current rows are always in `Namespace::Strict`. History rows are copies
//! of the *old* version written when the current row changes.
//!
//! `purge_history_before(collection, horizon)` deletes history rows whose
//! `system_to` is below the ordinal `horizon`. A birth record of a current
//! row is never deleted by purge.

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::engine::StrictEngine;

/// Trailer size appended to every history value: the 8-byte big-endian
/// `system_to` ordinal.
const HISTORY_TRAILER_LEN: usize = 8;

impl<S: StorageEngine> StrictEngine<S> {
    /// Record the supersession of an old row version in the history table.
    ///
    /// Called by write operations (update, delete) **before** the current row
    /// is overwritten or deleted. Reads the existing tuple bytes and writes
    /// them into `Namespace::StrictHistory` keyed by their system-time
    /// ordinal, appending the `system_to` ordinal trailer.
    pub(super) async fn record_history_supersession(
        &self,
        collection: &str,
        pk_bytes: &[u8],
        old_tuple: &[u8],
        system_to: i64,
    ) -> Result<(), LiteError> {
        // Slot 0 of the old tuple holds the ordinal the old version started
        // at. The history key stores it big-endian so keys sort by time.
        let state = self.get_state(collection)?;
        let old_values = super::crud::decode_tuple(&state, old_tuple)?;
        let system_from = super::crud::extract_system_from_values(&old_values);

        let hist_key = history_key(collection, system_from, pk_bytes);
        let hist_value = history_value(old_tuple, system_to);

        self.storage
            .put(Namespace::StrictHistory, &hist_key, &hist_value)
            .await
    }

    /// Purge history rows for `collection` whose `system_to` ordinal is below
    /// the ordinal `horizon`.
    ///
    /// Returns the number of history rows deleted.
    pub async fn purge_history_before(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        let state = self.get_state(collection)?;
        if !state.schema.bitemporal {
            // Collection is not bitemporal — no history table exists.
            return Ok(0);
        }

        let prefix = history_prefix(collection);
        let entries = self
            .storage
            .scan_prefix(Namespace::StrictHistory, &prefix)
            .await?;

        let mut to_delete: Vec<Vec<u8>> = Vec::new();
        for (key, value) in &entries {
            if let Some(system_to) = extract_system_to_from_value(value) {
                // A birth record ends at i64::MAX and is never below a horizon.
                if (system_to as i64) < horizon {
                    to_delete.push(key.clone());
                }
            }
        }

        let count = to_delete.len() as u64;
        let ops: Vec<WriteOp> = to_delete
            .into_iter()
            .map(|key| WriteOp::Delete {
                ns: Namespace::StrictHistory,
                key,
            })
            .collect();

        if !ops.is_empty() {
            self.storage.batch_write(&ops).await?;
        }

        Ok(count)
    }
}

/// Compose the history table key: `{collection_bytes}:{system_from_8be}:{pk_bytes}`.
pub(super) fn history_key(collection: &str, system_from: i64, pk_bytes: &[u8]) -> Vec<u8> {
    let mut key = collection.as_bytes().to_vec();
    key.push(b':');
    key.extend_from_slice(&(system_from as u64).to_be_bytes());
    key.push(b':');
    key.extend_from_slice(pk_bytes);
    key
}

/// Compose the scan prefix for a collection's history: `{collection_bytes}:`.
fn history_prefix(collection: &str) -> Vec<u8> {
    let mut prefix = collection.as_bytes().to_vec();
    prefix.push(b':');
    prefix
}

/// Compose the history value: tuple bytes concatenated with the 8-byte
/// big-endian `system_to` ordinal.
pub(super) fn history_value(tuple: &[u8], system_to: i64) -> Vec<u8> {
    let mut v = tuple.to_vec();
    v.extend_from_slice(&(system_to as u64).to_be_bytes());
    v
}

/// Extract the `system_to` ordinal from the trailer of a history value.
fn extract_system_to_from_value(value: &[u8]) -> Option<u64> {
    if value.len() < HISTORY_TRAILER_LEN {
        return None;
    }
    let trailer_start = value.len() - HISTORY_TRAILER_LEN;
    let bytes: [u8; 8] = value[trailer_start..].try_into().ok()?;
    Some(u64::from_be_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn history_key_roundtrip() {
        let key = history_key("orders", 1_700_000_000_000, b"pk42");
        // Starts with collection + ':'
        assert!(key.starts_with(b"orders:"));
        // 8 bytes of system_from_ms follow the colon
        let from_bytes: [u8; 8] = key[7..15].try_into().unwrap();
        assert_eq!(u64::from_be_bytes(from_bytes), 1_700_000_000_000u64);
    }

    #[test]
    fn history_value_system_to_extraction() {
        let tuple = vec![1u8, 2, 3, 4, 5];
        let system_to: i64 = 9_999_999;
        let val = history_value(&tuple, system_to);
        let extracted = extract_system_to_from_value(&val).unwrap();
        assert_eq!(extracted, system_to as u64);
    }

    #[test]
    fn history_value_too_short() {
        assert!(extract_system_to_from_value(&[1, 2, 3]).is_none());
    }
}
