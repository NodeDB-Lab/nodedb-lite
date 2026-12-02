// SPDX-License-Identifier: Apache-2.0

//! Ordered fts delivery and durable stream bookkeeping.

use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::sync::wire::{EngineKind, stream_id_for};

use crate::error::LiteError;
use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::StorageEngine;
use crate::sync::outbound::fts::{PendingFtsDelete, PendingFtsIndex, PendingFtsOperation};
use crate::sync::stream_seq::PendingStamp;

pub(super) async fn pending_fts_operations_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
) -> Result<Vec<PendingFtsOperation>, LiteError> {
    match &db.fts_outbound {
        Some(queue) => queue.drain_operations(crate::sync::PUSH_DRAIN_LIMIT).await,
        None => Ok(Vec::new()),
    }
}

pub(super) async fn stamp_fts_operation_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    operation: &mut PendingFtsOperation,
) -> Result<bool, LiteError> {
    let stream_id = stream_id_for(EngineKind::Fts, operation.collection());
    let namespace = operation.namespace();
    let candidate = operation.clone();
    let stamped = db
        .stream_seq
        .stamp_pending(
            stream_id,
            namespace,
            operation.durable_key().to_vec(),
            move |seq| candidate.encode_with_seq(seq),
            move |bytes| decode_sequence(namespace, bytes),
        )
        .await?;
    match stamped {
        PendingStamp::Ready(seq) => {
            operation.set_seq(seq);
            Ok(true)
        }
        PendingStamp::Retired => Ok(false),
    }
}

fn decode_sequence(namespace: Namespace, bytes: &[u8]) -> Result<u64, LiteError> {
    let decoded = match namespace {
        Namespace::FtsIndexPending => {
            zerompk::from_msgpack::<PendingFtsIndex>(bytes).map(|entry| entry.seq)
        }
        Namespace::FtsDeletePending => {
            zerompk::from_msgpack::<PendingFtsDelete>(bytes).map(|entry| entry.seq)
        }
        _ => return Err(protocol_error("invalid fts pending namespace")),
    };
    decoded.map_err(|error| LiteError::Serialization {
        detail: format!("fts pending sequence decode: {error}"),
    })
}

pub(super) async fn mark_fts_operation_in_flight_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    operation: &PendingFtsOperation,
) -> Result<(), LiteError> {
    if operation.seq() == 0 {
        return Err(protocol_error("cannot send an unstamped fts operation"));
    }
    let Some(queue) = &db.fts_outbound else {
        return Err(protocol_error("fts outbound queue is unavailable"));
    };
    queue.mark_operation_in_flight(operation).await
}

pub(super) async fn acknowledge_fts_operation_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    namespace: Namespace,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
) -> Result<(), LiteError> {
    let Some(queue) = db.fts_outbound.as_ref().map(Arc::clone) else {
        return Ok(());
    };
    let ack_admission = queue.admit_ack().await?;
    let tracker = Arc::clone(&db.stream_seq);
    let collection = collection.to_owned();
    // Retirement and its in-flight publication survive receive-task cancellation.
    tokio::spawn(async move {
        let _ack_admission = ack_admission;
        queue
            .retire_ack(&tracker, namespace, batch_id, &collection, applied_seq)
            .await
    })
    .await
    .map_err(|error| LiteError::JoinError {
        detail: format!("fts ACK retirement task: {error}"),
    })?
}

fn protocol_error(detail: impl Into<String>) -> LiteError {
    LiteError::Sync {
        detail: detail.into(),
    }
}
