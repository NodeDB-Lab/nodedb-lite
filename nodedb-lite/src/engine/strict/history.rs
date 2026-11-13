//! Bitemporal history tracking for strict document collections.
//!
//! When a collection is created with `bitemporal=true` (`schema.bitemporal`),
//! every mutation (insert, update, delete) writes a versioned row to the
//! `Namespace::StrictHistory` table.
//!
//! History key layout:
//!   `{collection_prefix}{system_from_8be}:{pk_bytes}`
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

use nodedb_columnar::VersionCut;
use nodedb_types::Namespace;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::engine::StrictEngine;

/// Trailer size appended to every history value: the 8-byte big-endian
/// `system_to` ordinal.
const HISTORY_TRAILER_LEN: usize = 8;

impl<S: StorageEngine> StrictEngine<S> {
    /// The history write that ends an old row version at `system_to`.
    ///
    /// Write operations (update, delete) commit it in the same storage
    /// batch that overwrites or deletes the current row. The entry holds the
    /// old tuple bytes, keyed by their system-time ordinal, with the
    /// `system_to` ordinal trailer.
    pub(super) fn history_supersession_op(
        &self,
        collection: &str,
        pk_bytes: &[u8],
        old_tuple: &[u8],
        system_to: i64,
    ) -> Result<WriteOp, LiteError> {
        // Slot 0 of the old tuple holds the ordinal the old version started
        // at. The history key stores it big-endian so keys sort by time.
        let state = self.get_state(collection)?;
        let old_values = super::crud::decode_tuple(&state, old_tuple)?;
        let system_from = super::crud::extract_system_from_values(&old_values);
        Ok(WriteOp::Put {
            ns: Namespace::StrictHistory,
            key: history_key(collection, system_from, pk_bytes),
            value: history_value(old_tuple, system_to),
        })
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
            super::key_validation::checked_history(&state, collection, key, value)?;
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

    /// The rows of `collection` the cut `cut` selects, values in current
    /// schema order.
    ///
    /// A version is visible at ordinal `t` when its `system_from <= t` and
    /// its `system_to > t`. `Current` reads at `i64::MAX`. `Current` and
    /// `At` rows ascend by primary key, as a current scan does. `All`
    /// answers every version, ascending by system time, ties by primary key.
    /// With `valid_at_ms`, only a version whose valid interval holds that
    /// instant passes.
    pub async fn rows_at(
        &self,
        collection: &str,
        cut: VersionCut,
        valid_at_ms: Option<i64>,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let mut versions = self.history_versions(collection, None).await?;
        match cut {
            VersionCut::All => {}
            VersionCut::Current => versions.retain(|v| v.visible_at(i64::MAX)),
            VersionCut::At(ordinal) => versions.retain(|v| v.visible_at(ordinal)),
        }
        if !matches!(cut, VersionCut::All) {
            versions.sort_by(|a, b| a.pk_bytes.cmp(&b.pk_bytes));
        }
        Ok(versions
            .into_iter()
            .filter(|v| v.covers(valid_at_ms))
            .map(|v| v.values)
            .collect())
    }

    /// The row of `collection` with primary key `pk` visible at `ordinal`,
    /// when it covers `valid_at_ms`.
    pub async fn get_at(
        &self,
        collection: &str,
        pk: &Value,
        ordinal: i64,
        valid_at_ms: Option<i64>,
    ) -> Result<Option<Vec<Value>>, LiteError> {
        let state = self.get_state(collection)?;
        let key = state.storage_key_from_pk(collection, pk)?;
        let pk_bytes = &key[super::key::collection_prefix(collection).len()..];
        Ok(self
            .history_versions(collection, Some(pk_bytes))
            .await?
            .into_iter()
            .find(|v| v.visible_at(ordinal))
            .filter(|v| v.covers(valid_at_ms))
            .map(|v| v.values))
    }

    /// Read a historical row through its explicit internal storage identity.
    pub(crate) async fn get_at_by_doc_id(
        &self,
        collection: &str,
        doc_id: &str,
        ordinal: i64,
    ) -> Result<Option<Vec<Value>>, LiteError> {
        let suffix =
            crate::index::key::key_of_doc_id(doc_id).ok_or_else(|| LiteError::Corrupted {
                detail: format!("strict index identity '{doc_id}' is malformed"),
            })?;
        Ok(self
            .history_versions(collection, Some(&suffix))
            .await?
            .into_iter()
            .find(|version| version.visible_at(ordinal))
            .map(|version| version.values))
    }

    /// End every current row of `collection` and remove it, in one storage
    /// batch. On a bitemporal collection each row's history entry ends at one
    /// fresh ordinal, so a read at a later cut sees no row.
    pub(crate) async fn truncate_rows(&self, collection: &str) -> Result<(), LiteError> {
        let state = self.get_state(collection)?;
        let prefix = history_prefix(collection);
        let entries = self.storage.scan_prefix(Namespace::Strict, &prefix).await?;
        let system_to = state.schema.bitemporal.then(next_system_ordinal);
        let mut ops = Vec::with_capacity(entries.len() * 2);
        for (key, tuple) in entries {
            super::key_validation::checked_row(&state, collection, &key, &tuple)?;
            if let Some(system_to) = system_to {
                ops.push(self.history_supersession_op(
                    collection,
                    &key[prefix.len()..],
                    &tuple,
                    system_to,
                )?);
            }
            ops.push(WriteOp::Delete {
                ns: Namespace::Strict,
                key,
            });
        }
        self.commit(collection, ops).await
    }

    /// Every stored version of `collection`, ascending by system time. With
    /// `pk_bytes`, only the versions of that primary key.
    async fn history_versions(
        &self,
        collection: &str,
        pk_bytes: Option<&[u8]>,
    ) -> Result<Vec<StrictVersion>, LiteError> {
        let state = self.get_state(collection)?;
        let prefix = history_prefix(collection);
        let entries = self
            .storage
            .scan_prefix(Namespace::StrictHistory, &prefix)
            .await?;
        let mut versions = Vec::new();
        for (key, value) in entries {
            let values = super::key_validation::checked_history(&state, collection, &key, &value)?;
            let rest = &key[prefix.len()..];
            let (Some(from), Some(pk)) = (rest.get(..8), rest.get(9..)) else {
                return Err(corrupt(collection, "key"));
            };
            if pk_bytes.is_some_and(|wanted| wanted != pk) {
                continue;
            }
            let system_to =
                extract_system_to_from_value(&value).ok_or_else(|| corrupt(collection, "value"))?;
            let from: [u8; 8] = from.try_into().map_err(|_| corrupt(collection, "key"))?;
            versions.push(StrictVersion {
                system_from: u64::from_be_bytes(from) as i64,
                system_to: system_to as i64,
                pk_bytes: pk.to_vec(),
                values,
            });
        }
        Ok(versions)
    }
}

/// One stored version of a strict row.
struct StrictVersion {
    system_from: i64,
    system_to: i64,
    pk_bytes: Vec<u8>,
    /// The row in current schema order. Slots 1 and 2 hold its valid
    /// interval in milliseconds.
    values: Vec<Value>,
}

impl StrictVersion {
    /// A `system_to` of `i64::MAX` is a current row's birth entry: it stays
    /// visible at every ordinal from its `system_from` on.
    fn visible_at(&self, ordinal: i64) -> bool {
        self.system_from <= ordinal && (self.system_to == i64::MAX || ordinal < self.system_to)
    }

    fn covers(&self, valid_at_ms: Option<i64>) -> bool {
        let Some(at) = valid_at_ms else {
            return true;
        };
        let bound = |slot: usize, open: i64| match self.values.get(slot) {
            Some(Value::Integer(ms)) => *ms,
            _ => open,
        };
        bound(1, i64::MIN) <= at && at < bound(2, i64::MAX)
    }
}

fn corrupt(collection: &str, part: &str) -> LiteError {
    LiteError::Serialization {
        detail: format!("strict history {part} of '{collection}' is malformed"),
    }
}

/// Compose the history table key: `{collection_prefix}{system_from_8be}:{pk_bytes}`.
pub(super) fn history_key(collection: &str, system_from: i64, pk_bytes: &[u8]) -> Vec<u8> {
    let mut key = super::key::collection_prefix(collection);
    key.extend_from_slice(&(system_from as u64).to_be_bytes());
    key.push(b':');
    key.extend_from_slice(pk_bytes);
    key
}

/// Compose the scan prefix for a collection's history: `collection_prefix(collection)`.
fn history_prefix(collection: &str) -> Vec<u8> {
    super::key::collection_prefix(collection)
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
        let collection = "orders:regional";
        let prefix = super::super::key::collection_prefix(collection);
        let pk = b"\xffSK\x04pk42\x00\x01";
        let ordinal = 1_700_000_000_000;
        let key = history_key(collection, ordinal, pk);
        assert_eq!(
            super::super::key::collection_of_key(&key).as_deref(),
            Some(collection)
        );
        let suffix = key
            .strip_prefix(prefix.as_slice())
            .expect("exact authority prefix");
        let from_bytes: [u8; 8] = suffix[..8].try_into().expect("ordinal bytes");
        assert_eq!(i64::from_be_bytes(from_bytes), ordinal);
        assert_eq!(suffix[8], b':');
        assert_eq!(&suffix[9..], pk);
        assert_eq!(
            key,
            [
                prefix,
                ordinal.to_be_bytes().to_vec(),
                vec![b':'],
                pk.to_vec()
            ]
            .concat()
        );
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
