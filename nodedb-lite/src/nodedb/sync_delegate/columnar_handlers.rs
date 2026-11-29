//! Durable columnar delivery callbacks for inserts and deletes.

use crate::{
    error::LiteError,
    nodedb::core::NodeDbLite,
    storage::engine::StorageEngine,
    sync::{
        outbound::{columnar::PendingColumnarEntry, durable_queue::PendingPayload},
        stream_seq::PendingStamp,
    },
};

pub(super) async fn pending_columnar_batches_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
) -> Result<Vec<(Vec<u8>, PendingColumnarEntry)>, LiteError> {
    match &db.columnar_outbound {
        Some(queue) => queue.drain_batch(crate::sync::PUSH_DRAIN_LIMIT).await,
        None => Ok(Vec::new()),
    }
}

pub(super) async fn stamp_columnar_batch_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    key: &[u8],
    batch: &mut PendingColumnarEntry,
) -> Result<bool, LiteError> {
    let Some(queue) = &db.columnar_outbound else {
        return Ok(false);
    };
    match queue.stamp(&db.stream_seq, key, batch).await? {
        PendingStamp::Ready(seq) => {
            PendingPayload::set_seq(batch, seq);
            Ok(true)
        }
        PendingStamp::Retired => Ok(false),
    }
}

pub(super) async fn mark_columnar_batch_in_flight_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    batch: &PendingColumnarEntry,
) -> Result<(), LiteError> {
    match &db.columnar_outbound {
        Some(queue) => queue.mark_in_flight(batch).await,
        None => Ok(()),
    }
}

pub(super) async fn acknowledge_columnar_batch_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
) -> Result<(), LiteError> {
    let Some(queue) = &db.columnar_outbound else {
        return Ok(());
    };
    queue
        .retire_applied(&db.stream_seq, batch_id, collection, applied_seq)
        .await
}
