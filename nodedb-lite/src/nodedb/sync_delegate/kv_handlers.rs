//! Durable kv delivery callbacks.

use crate::{
    error::LiteError,
    nodedb::core::NodeDbLite,
    storage::engine::StorageEngine,
    sync::{outbound::kv::PendingKvWrite, stream_seq::PendingStamp},
};

pub(super) async fn pending_kv_writes_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
) -> Result<Vec<(Vec<u8>, PendingKvWrite)>, LiteError> {
    match &db.kv_outbound {
        Some(queue) => queue.drain(crate::sync::PUSH_DRAIN_LIMIT).await,
        None => Ok(Vec::new()),
    }
}

pub(super) async fn stamp_kv_write_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    key: &[u8],
    write: &mut PendingKvWrite,
) -> Result<bool, LiteError> {
    let Some(queue) = &db.kv_outbound else {
        return Ok(false);
    };
    match queue.stamp(&db.stream_seq, key, write).await? {
        PendingStamp::Ready(seq) => {
            write.seq = seq;
            Ok(true)
        }
        PendingStamp::Retired => Ok(false),
    }
}

pub(super) async fn mark_kv_write_in_flight_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    write: &PendingKvWrite,
) -> Result<(), LiteError> {
    match &db.kv_outbound {
        Some(queue) => queue.mark_in_flight(write).await,
        None => Ok(()),
    }
}

pub(super) async fn retire_kv_write_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
) -> Result<(), LiteError> {
    let Some(queue) = &db.kv_outbound else {
        return Ok(());
    };
    queue
        .retire_applied(&db.stream_seq, batch_id, collection, applied_seq)
        .await
}
