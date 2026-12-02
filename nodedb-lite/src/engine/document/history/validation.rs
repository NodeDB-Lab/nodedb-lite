// SPDX-License-Identifier: Apache-2.0

//! Read-only startup checks for every persisted history identity.

use super::key::{decode_latest_key, decode_versioned_key};
use crate::{error::LiteError, storage::engine::StorageEngine};
use nodedb_types::Namespace;

/// Check both complete namespaces before startup writes or history backfill.
pub async fn validate_storage_keys<S: StorageEngine>(storage: &S) -> Result<(), LiteError> {
    for namespace in [Namespace::DocumentHistory, Namespace::LatestVersion] {
        let mut start: Option<Vec<u8>> = None;
        loop {
            let keys = storage
                .scan_keys_range(namespace, start.as_deref(), None, 128)
                .await?;
            if keys.is_empty() {
                break;
            }
            for key in &keys {
                match namespace {
                    Namespace::DocumentHistory => {
                        decode_versioned_key(key)?;
                    }
                    _ => {
                        decode_latest_key(key)?;
                    }
                }
            }
            if let Some(mut last) = keys.into_iter().last() {
                last.push(0);
                start = Some(last);
            }
        }
    }
    Ok(())
}

#[cfg(test)]
#[path = "validation_tests.rs"]
mod tests;
