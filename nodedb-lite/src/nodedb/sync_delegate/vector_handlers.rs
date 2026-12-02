// SPDX-License-Identifier: Apache-2.0

//! Ordered vector delivery and durable stream bookkeeping.

use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::sync::wire::{EngineKind, stream_id_for};

use crate::error::LiteError;
use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::StorageEngine;
use crate::sync::outbound::vector::{
    PendingVectorDelete, PendingVectorInsert, PendingVectorOperation,
};
use crate::sync::stream_seq::PendingStamp;

pub(super) async fn pending_vector_operations_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
) -> Result<Vec<PendingVectorOperation>, LiteError> {
    match &db.vector_outbound {
        Some(queue) => queue.drain_operations(crate::sync::PUSH_DRAIN_LIMIT).await,
        None => Ok(Vec::new()),
    }
}

pub(super) async fn stamp_vector_operation_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    operation: &mut PendingVectorOperation,
) -> Result<bool, LiteError> {
    let stream_id = stream_id_for(EngineKind::Vector, operation.collection());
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
        Namespace::VectorInsertPending => {
            zerompk::from_msgpack::<PendingVectorInsert>(bytes).map(|entry| entry.seq)
        }
        Namespace::VectorDeletePending => {
            zerompk::from_msgpack::<PendingVectorDelete>(bytes).map(|entry| entry.seq)
        }
        _ => return Err(protocol_error("invalid vector pending namespace")),
    };
    decoded.map_err(|error| LiteError::Serialization {
        detail: format!("vector pending sequence decode: {error}"),
    })
}

pub(super) async fn mark_vector_operation_in_flight_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    operation: &PendingVectorOperation,
) -> Result<(), LiteError> {
    if operation.seq() == 0 {
        return Err(protocol_error("cannot send an unstamped vector operation"));
    }
    let Some(queue) = &db.vector_outbound else {
        return Err(protocol_error("vector outbound queue is unavailable"));
    };
    let batch_id = operation.batch_id();
    let key = operation.durable_key().to_vec();
    match operation {
        PendingVectorOperation::Insert { .. } => queue.mark_insert_in_flight(batch_id, key).await,
        PendingVectorOperation::Delete { .. } => queue.mark_delete_in_flight(batch_id, key).await,
    }
    Ok(())
}

pub(super) async fn acknowledge_vector_operation_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    namespace: Namespace,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
) -> Result<(), LiteError> {
    let Some(queue) = db.vector_outbound.as_ref().map(Arc::clone) else {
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
        detail: format!("vector ACK retirement task: {error}"),
    })?
}

fn protocol_error(detail: impl Into<String>) -> LiteError {
    LiteError::Sync {
        detail: detail.into(),
    }
}
