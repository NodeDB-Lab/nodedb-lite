// SPDX-License-Identifier: Apache-2.0
//! The outbound queue side of a purge.

#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::prepared_outbound::PreparedOutboundBatch;

use super::super::source_commit::OwnedSourceCommit;

/// What the outbound side of one purge queues for Origin.
pub(super) struct OutboundPurge<'a> {
    pub(super) collection: &'a str,
    pub(super) doc_id: &'a str,
    /// The vector indexes that held the document.
    #[cfg(feature = "vector")]
    pub(super) held: &'a [VectorIndexKey],
    /// The document syncs, so Origin takes the deletes.
    pub(super) sync: bool,
    /// A text index held the document.
    pub(super) text: bool,
}

/// Join the vector and text queue batches of `purge` to `source`.
///
/// Each batch drops the document's pending entries that hold its values
/// and never left the device. No later entry depends on such an entry. A
/// sent entry stays until Origin acknowledges it, as a queued CRDT delta
/// does. A syncing document also queues a delete for each vector index and
/// for its text, so Origin drops the values it holds.
///
/// Returns the entries dropped.
pub(super) async fn stage_outbound_purge<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    source: &mut OwnedSourceCommit<S>,
    purge: OutboundPurge<'_>,
) -> Result<u64, LiteError> {
    let mut dropped = 0u64;
    #[cfg(feature = "vector")]
    if let Some(queue) = &engine.vector_outbound {
        let deletes = if purge.sync {
            super::vectors::outbound_deletes(purge.collection, purge.doc_id, purge.held)
        } else {
            Vec::new()
        };
        let (batch, removed) = queue
            .prepare_purge(purge.collection, purge.doc_id, deletes)
            .await?;
        dropped = dropped.saturating_add(removed);
        source
            .native_queues
            .push(PreparedOutboundBatch::Vector(batch));
    }
    if let Some(queue) = &engine.fts_outbound {
        let (batch, removed) = queue
            .prepare_purge(purge.collection, purge.doc_id, purge.sync && purge.text)
            .await?;
        dropped = dropped.saturating_add(removed);
        source.native_queues.push(PreparedOutboundBatch::Fts(batch));
    }
    Ok(dropped)
}
