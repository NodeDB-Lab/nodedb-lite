//! Durable timeseries delivery callbacks.

use crate::{
    error::LiteError,
    nodedb::core::NodeDbLite,
    storage::engine::StorageEngine,
    sync::{outbound::timeseries::PendingTimeseriesBatch, stream_seq::PendingStamp},
};

pub(super) async fn pending_timeseries_batches_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
) -> Result<Vec<(Vec<u8>, PendingTimeseriesBatch)>, LiteError> {
    match &db.timeseries_outbound {
        Some(queue) => queue.drain_batch(crate::sync::PUSH_DRAIN_LIMIT).await,
        None => Ok(Vec::new()),
    }
}

pub(super) async fn stamp_timeseries_batch_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    key: &[u8],
    batch: &mut PendingTimeseriesBatch,
) -> Result<bool, LiteError> {
    let Some(queue) = &db.timeseries_outbound else {
        return Ok(false);
    };
    match queue.stamp(&db.stream_seq, key, batch).await? {
        PendingStamp::Ready(seq) => {
            batch.seq = seq;
            Ok(true)
        }
        PendingStamp::Retired => Ok(false),
    }
}

pub(super) async fn mark_timeseries_batch_in_flight_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    batch: &PendingTimeseriesBatch,
) -> Result<(), LiteError> {
    match &db.timeseries_outbound {
        Some(queue) => queue.mark_in_flight(batch).await,
        None => Ok(()),
    }
}

pub(super) async fn acknowledge_timeseries_batch_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
) -> Result<(), LiteError> {
    let Some(queue) = &db.timeseries_outbound else {
        return Ok(());
    };
    queue
        .retire_applied_ack(&db.stream_seq, batch_id, collection, applied_seq)
        .await
}
