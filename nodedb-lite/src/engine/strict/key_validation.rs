// SPDX-License-Identifier: Apache-2.0

//! Authoritative key checks before restored strict rows become readable.

use nodedb_types::{Namespace, Value};

use super::crud::{decode_tuple, extract_system_from_values};
use super::engine::CollectionState;
use super::history::history_key;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

pub(super) fn checked_row(
    state: &CollectionState,
    collection: &str,
    key: &[u8],
    bytes: &[u8],
) -> Result<Vec<Value>, LiteError> {
    let values = decode_tuple(state, bytes)?;
    let expected = state
        .storage_key(collection, &values)
        .map_err(|error| invalid(collection, &error.to_string()))?;
    if expected != key {
        return Err(invalid(
            collection,
            "stored key differs from its complete row identity",
        ));
    }
    Ok(values)
}

pub(super) fn checked_history(
    state: &CollectionState,
    collection: &str,
    key: &[u8],
    bytes: &[u8],
) -> Result<Vec<Value>, LiteError> {
    let end = bytes
        .len()
        .checked_sub(8)
        .ok_or_else(|| invalid(collection, "history interval is absent"))?;
    let values = decode_tuple(state, &bytes[..end])?;
    let suffix = state
        .key_from_row(&values)
        .and_then(|key| key.encoded())
        .map_err(|error| invalid(collection, &error.to_string()))?;
    let expected = history_key(collection, extract_system_from_values(&values), &suffix);
    if expected != key {
        return Err(invalid(
            collection,
            "history key differs from its complete row identity",
        ));
    }
    Ok(values)
}

pub(super) async fn check_restored<S: StorageEngine>(
    storage: &S,
    states: &std::collections::HashMap<String, std::sync::Arc<CollectionState>>,
) -> Result<(), LiteError> {
    for namespace in [Namespace::Strict, Namespace::StrictHistory] {
        let mut after = None;
        loop {
            let page = storage
                .scan_prefix_from_budgeted(namespace, b"", after.as_deref(), 256, 1024 * 1024)
                .await?;
            if page.entries.is_empty() {
                break;
            }
            for (key, bytes) in &page.entries {
                let collection = super::key::collection_of_key(key).ok_or_else(|| {
                    invalid("<unknown>", "collection authority prefix is malformed")
                })?;
                let state = states.get(&collection).ok_or_else(|| {
                    invalid(&collection, "stored key has no registered strict schema")
                })?;
                if namespace == Namespace::Strict {
                    checked_row(state, &collection, key, bytes)?;
                } else {
                    checked_history(state, &collection, key, bytes)?;
                }
            }
            let last = page.entries.last().map(|(key, _)| key.clone());
            if last == after {
                return Err(invalid("<unknown>", "storage cursor did not advance"));
            }
            after = last;
        }
    }
    Ok(())
}

fn invalid(collection: &str, reason: &str) -> LiteError {
    LiteError::Corrupted {
        detail: format!(
            "strict collection '{collection}' has an invalid key layout: {reason}; recreate the collection with the current format"
        ),
    }
}
