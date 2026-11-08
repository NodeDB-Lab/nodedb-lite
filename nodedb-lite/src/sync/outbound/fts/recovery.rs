// SPDX-License-Identifier: Apache-2.0

//! Recover ACK correlation IDs without changing persisted payloads.

use super::{PendingFtsDelete, PendingFtsIndex};
use crate::{error::LiteError, storage::engine::StorageEngine};
use nodedb_types::Namespace;

const RECOVERY_PAGE: usize = 256;

pub(super) async fn next_batch_id<S: StorageEngine>(storage: &S) -> Result<u64, LiteError> {
    let mut highest = 0;
    for namespace in [Namespace::FtsIndexPending, Namespace::FtsDeletePending] {
        let mut start = Vec::new();
        loop {
            let page = storage.scan_range(namespace, &start, RECOVERY_PAGE).await?;
            let Some((last_key, _)) = page.last() else {
                break;
            };
            // Appending zero excludes the previous key without skipping its successor.
            start.clone_from(last_key);
            start.push(0);
            for (_, payload) in page {
                let batch_id = match namespace {
                    Namespace::FtsIndexPending => zerompk::from_msgpack::<PendingFtsIndex>(&payload)
                        .map(|entry| entry.batch_id),
                    _ => zerompk::from_msgpack::<PendingFtsDelete>(&payload)
                        .map(|entry| entry.batch_id),
                }.map_err(|error| LiteError::Serialization {
                    detail: format!("FTS batch ID recovery in {namespace:?}: {error}; inspect pending outbound payloads before reopening"),
                })?;
                highest = highest.max(batch_id);
            }
        }
    }
    highest.checked_add(1).ok_or_else(|| LiteError::Backpressure {
        detail: format!("FTS batch counter exhausted at {highest}: acknowledge pending entries before reopening the queue"),
    })
}
