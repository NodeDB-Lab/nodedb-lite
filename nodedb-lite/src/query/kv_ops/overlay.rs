// SPDX-License-Identifier: Apache-2.0
//! Helpers for reading and merging the frozen KV write-buffer overlay under a snapshot pin.

use std::borrow::Cow;
use std::collections::BTreeMap;

use nodedb_types::Namespace;

use super::reads::{decode_value, is_expired, split_kv_key};
use crate::error::LiteError;
use crate::nodedb::KvOverlay;
use crate::storage::engine::{KvPair, StorageEngine};
use crate::storage::pinned_read::PinnedRead;

/// Decode one overlay entry if present: `None` means absent from overlay,
/// `Some(None)` means deleted or expired, and `Some(Some(bytes))` means live.
pub(crate) fn decode_overlay_entry(entry: Option<&Option<Vec<u8>>>) -> Option<Option<Vec<u8>>> {
    entry.map(|slot| match slot {
        Some(stored) => decode_value(stored).and_then(|(deadline, user_bytes)| {
            if is_expired(deadline) {
                None
            } else {
                Some(user_bytes.to_vec())
            }
        }),
        None => None,
    })
}

/// Read the raw encoded KV entry (`deadline || body`) for `rkey`, checking
/// `pin.kv_overlay()` before falling through to `storage`.
pub(crate) async fn read_stored_with_pin<'a, S: StorageEngine>(
    storage: &S,
    pin: Option<&'a PinnedRead>,
    rkey: &[u8],
) -> Result<Option<Cow<'a, [u8]>>, LiteError> {
    if let Some(pin) = pin {
        pin.check_active()?;
        if let Some(entry) = pin.kv_overlay().get(rkey) {
            return Ok(entry.as_deref().map(Cow::Borrowed));
        }
    }
    storage
        .get(Namespace::Kv, rkey)
        .await
        .map(|opt| opt.map(Cow::Owned))
        .map_err(|e| LiteError::Storage {
            detail: e.to_string(),
        })
}

/// Collect raw overlay entries for `collection` whose user key falls in `[start, end)`.
pub(crate) fn overlay_in_range<'a>(
    overlay: &'a KvOverlay,
    collection: &str,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
) -> Vec<(&'a [u8], Option<&'a [u8]>)> {
    let min = start.unwrap_or(b"");
    overlay
        .iter()
        .filter_map(|(composite_key, value)| {
            let (coll, user_key) = split_kv_key(composite_key)?;
            if coll != collection {
                return None;
            }
            if user_key < min || end.is_some_and(|e| user_key >= e) {
                return None;
            }
            Some((user_key, value.as_deref()))
        })
        .collect()
}

/// Merge raw storage `entries` with `overlay_entries` in sorted user-key order,
/// then drop malformed or expired entries.
///
/// Overlay writes override storage rows before expiry filtering so a newer
/// expired or tombstoned overlay write hides an older live storage row.
pub(crate) fn merge_overlay_entries(
    collection: &str,
    storage_entries: Vec<KvPair>,
    overlay_entries: &[(&[u8], Option<&[u8]>)],
) -> Vec<(Vec<u8>, Vec<u8>)> {
    if overlay_entries.is_empty() {
        let mut found = Vec::with_capacity(storage_entries.len());
        for (composite_key, raw_value) in storage_entries {
            let Some((coll, user_key)) = split_kv_key(&composite_key) else {
                continue;
            };
            if coll != collection {
                break;
            }
            let Some((deadline, user_bytes)) = decode_value(&raw_value) else {
                continue;
            };
            if is_expired(deadline) {
                continue;
            }
            found.push((user_key.to_vec(), user_bytes.to_vec()));
        }
        return found;
    }

    let mut merged: BTreeMap<&[u8], &[u8]> = BTreeMap::new();
    for (composite_key, raw_value) in &storage_entries {
        let Some((coll, user_key)) = split_kv_key(composite_key) else {
            continue;
        };
        if coll != collection {
            break;
        }
        merged.insert(user_key, raw_value.as_slice());
    }
    for &(user_key, value) in overlay_entries {
        match value {
            Some(raw) => {
                merged.insert(user_key, raw);
            }
            None => {
                merged.remove(user_key);
            }
        }
    }
    merged
        .into_iter()
        .filter_map(|(user_key, raw_value)| {
            let (deadline, user_bytes) = decode_value(raw_value)?;
            if is_expired(deadline) {
                None
            } else {
                Some((user_key.to_vec(), user_bytes.to_vec()))
            }
        })
        .collect()
}
