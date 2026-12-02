// SPDX-License-Identifier: Apache-2.0

//! The outbound side of a document purge: drop the text entries that never
//! left the device, and queue one delete for Origin.

use std::sync::Arc;

use nodedb_types::Namespace;

use super::{FtsOutbound, FtsPreparedBatch, PendingFtsOperation, state::Shared};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};

impl<S: StorageEngine> FtsOutbound<S> {
    /// Prepare the purge of document `doc_id` of `collection` as one batch.
    ///
    /// The batch drops each index entry of the document that never left the
    /// device, staged or durable: it holds the document's text, and Origin
    /// holds no entry that depends on it. A sent entry stays until its
    /// acknowledgement retires it. With `queue_delete`, the batch also
    /// queues a delete, so Origin drops the text it already holds.
    ///
    /// Returns the batch and the entries it drops.
    pub(crate) async fn prepare_purge(
        &self,
        collection: &str,
        doc_id: &str,
        queue_delete: bool,
    ) -> Result<(FtsPreparedBatch<S>, u64), LiteError> {
        let contributions = if queue_delete {
            vec![
                self.prepare_document_entries(collection, &[(doc_id.to_owned(), Vec::new())])
                    .await?,
            ]
        } else {
            Vec::new()
        };
        FtsPreparedBatch::bind_owned(
            Arc::clone(&self.storage),
            Arc::clone(&self.shared),
            contributions,
            Some((collection, doc_id)),
        )
        .await
    }
}

/// The durable keys of the index entries of `doc_id` of `collection` that
/// never left the device: no stream sequence and no send in flight.
///
/// Call under the queue's IO lease.
pub(super) async fn unsent_durable<S: StorageEngine>(
    storage: &S,
    shared: &Shared,
    collection: &str,
    doc_id: &str,
) -> Result<Vec<Vec<u8>>, LiteError> {
    let entries = storage.scan_prefix(Namespace::FtsIndexPending, b"").await?;
    let state = shared.state.lock_or_recover();
    let mut keys = Vec::new();
    for (key, payload) in entries {
        let operation = PendingFtsOperation::decode(Namespace::FtsIndexPending, key, &payload)?;
        let in_flight =
            state
                .in_flight
                .get(&operation.batch_id())
                .is_some_and(|(namespace, key)| {
                    *namespace == operation.namespace() && key == operation.durable_key()
                });
        let PendingFtsOperation::Index { key, entry } = operation else {
            continue;
        };
        if entry.collection == collection && entry.doc_id == doc_id && entry.seq == 0 && !in_flight
        {
            keys.push(key);
        }
    }
    Ok(keys)
}
