//! Engine-level ack dispatch helpers — called from `dispatch_frame`.
//!
//! Each function handles one ack message type, applies `AckStatus` handling
//! (frontier-advance on Applied/Duplicate, fenced-flag on Fenced, warn on Gap),
//! then calls the appropriate `delegate.acknowledge_*` method.
//!
//! An ack whose body does not decode names no entry. Nothing is retired and
//! nothing is fenced. The entry stays in flight until reconnect, which
//! clears the in-flight set and re-sends it.

use std::sync::Arc;

use nodedb_types::sync::wire::{AckStatus, EngineKind, SyncFrame, stream_id_for};

use super::inbound_body::decode_body;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

/// What Lite does with an engine ack whose body does not decode.
const UNDECODABLE_ACK: &str = "the entry stays in flight until reconnect";

pub(super) async fn handle_columnar_insert_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<nodedb_types::sync::wire::ColumnarInsertAckMsg>(
        client,
        frame,
        UNDECODABLE_ACK,
    )
    .await
    else {
        return;
    };
    handle_columnar_ack(
        client,
        delegate,
        ack.batch_id,
        &ack.collection,
        ack.applied_seq,
        &ack.status,
    )
    .await;
}

pub(super) async fn handle_columnar_delete_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<nodedb_types::sync::wire::ColumnarDeleteAckMsg>(
        client,
        frame,
        UNDECODABLE_ACK,
    )
    .await
    else {
        return;
    };
    if let (AckStatus::Rejected { .. }, Some(reason)) = (&ack.status, &ack.reject_reason) {
        tracing::error!(collection = %ack.collection, batch_id = ack.batch_id,
            accepted = ack.accepted, rejected = ack.rejected, %reason,
            "Origin rejected columnar delete");
    }
    handle_columnar_ack(
        client,
        delegate,
        ack.batch_id,
        &ack.collection,
        ack.applied_seq,
        &ack.status,
    )
    .await;
}

/// Apply one columnar ACK. Inserts and deletes share one durable queue and
/// one sequence stream, so both ACK kinds retire through the same path.
async fn handle_columnar_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
    status: &AckStatus,
) {
    match status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = status {
                tracing::error!(collection, batch_id, %reason,
                    "Origin rejected columnar entry; retirement requires its consumed frontier");
            }
            if let Err(error) = delegate
                .acknowledge_columnar_batch(batch_id, collection, applied_seq)
                .await
            {
                tracing::error!(collection, batch_id, %error,
                    "columnar ACK retirement failed; correlation retained and push halted");
                client.set_fenced();
            }
        }
        AckStatus::Accepted => {}
        AckStatus::Fenced => {
            tracing::error!(
                collection,
                batch_id,
                "Origin fenced columnar producer; push halted"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection,
                batch_id,
                expected,
                applied_seq,
                "columnar sequence gap; durable entries retry in order"
            );
            delegate.clear_engine_in_flight().await;
        }
    }
}

pub(super) async fn handle_vector_insert_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) =
        decode_body::<nodedb_types::sync::wire::VectorInsertAckMsg>(client, frame, UNDECODABLE_ACK)
            .await
    else {
        return;
    };
    handle_vector_ack(
        client,
        delegate,
        nodedb_types::Namespace::VectorInsertPending,
        ack.batch_id,
        &ack.collection,
        ack.applied_seq,
        &ack.status,
    )
    .await;
}

pub(super) async fn handle_vector_delete_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) =
        decode_body::<nodedb_types::sync::wire::VectorDeleteAckMsg>(client, frame, UNDECODABLE_ACK)
            .await
    else {
        return;
    };
    handle_vector_ack(
        client,
        delegate,
        nodedb_types::Namespace::VectorDeletePending,
        ack.batch_id,
        &ack.collection,
        ack.applied_seq,
        &ack.status,
    )
    .await;
}

async fn handle_vector_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    namespace: nodedb_types::Namespace,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
    status: &AckStatus,
) {
    match status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = status {
                tracing::error!(collection, batch_id, %reason, "Origin permanently rejected vector operation");
            }
            if let Err(error) = delegate
                .acknowledge_vector_operation(namespace, batch_id, collection, applied_seq)
                .await
            {
                tracing::error!(collection, batch_id, applied_seq, %error,
                    "vector ACK retirement failed; pending bytes retained and push halted");
                client.set_fenced();
            }
        }
        AckStatus::Accepted => {}
        AckStatus::Fenced => {
            tracing::error!(
                collection,
                batch_id,
                "Origin fenced vector producer; push halted"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection,
                batch_id,
                expected,
                applied_seq,
                "vector sequence gap; durable operations will retry in order"
            );
            delegate.clear_engine_in_flight().await;
        }
    }
}

pub(super) async fn handle_fts_index_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) =
        decode_body::<nodedb_types::sync::wire::FtsIndexAckMsg>(client, frame, UNDECODABLE_ACK)
            .await
    else {
        return;
    };
    handle_fts_ack(
        client,
        delegate,
        nodedb_types::Namespace::FtsIndexPending,
        ack.batch_id,
        &ack.collection,
        ack.applied_seq,
        &ack.status,
    )
    .await;
}

pub(super) async fn handle_fts_delete_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) =
        decode_body::<nodedb_types::sync::wire::FtsDeleteAckMsg>(client, frame, UNDECODABLE_ACK)
            .await
    else {
        return;
    };
    handle_fts_ack(
        client,
        delegate,
        nodedb_types::Namespace::FtsDeletePending,
        ack.batch_id,
        &ack.collection,
        ack.applied_seq,
        &ack.status,
    )
    .await;
}

async fn handle_fts_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    namespace: nodedb_types::Namespace,
    batch_id: u64,
    collection: &str,
    applied_seq: u64,
    status: &AckStatus,
) {
    match status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = status {
                tracing::error!(collection, batch_id, %reason, "Origin permanently rejected fts operation");
            }
            if let Err(error) = delegate
                .acknowledge_fts_operation(namespace, batch_id, collection, applied_seq)
                .await
            {
                tracing::error!(collection, batch_id, applied_seq, %error,
                    "fts ACK retirement failed; pending bytes retained and push halted");
                client.set_fenced();
            }
        }
        AckStatus::Accepted => {}
        AckStatus::Fenced => {
            tracing::error!(
                collection,
                batch_id,
                "Origin fenced fts producer; push halted"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection,
                batch_id,
                expected,
                applied_seq,
                "fts sequence gap; durable operations will retry in order"
            );
            delegate.clear_engine_in_flight().await;
        }
    }
}

pub(super) async fn handle_spatial_insert_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<nodedb_types::sync::wire::SpatialInsertAckMsg>(
        client,
        frame,
        UNDECODABLE_ACK,
    )
    .await
    else {
        return;
    };
    tracing::debug!(
        collection = %ack.collection,
        field = %ack.field,
        doc_id = %ack.doc_id,
        batch_id = ack.batch_id,
        accepted = ack.accepted,
        "SpatialInsertAck received from Origin"
    );
    match &ack.status {
        AckStatus::Applied | AckStatus::Duplicate => {
            let stream_id = stream_id_for(EngineKind::Spatial, &ack.collection);
            delegate.record_stream_ack(stream_id, ack.applied_seq).await;
            // Delete-on-ack: remove the in-flight record and delete the durable entry.
            delegate.ack_spatial_insert_in_flight(ack.batch_id).await;
        }
        AckStatus::Accepted => {
            // Provisional admission, not a terminal outcome: the entry
            // stays in flight until Origin reports whether it applied.
        }
        AckStatus::Fenced => {
            tracing::error!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                "SpatialInsertAck: producer fenced by Origin; halting push"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                expected,
                applied_seq = ack.applied_seq,
                "SpatialInsertAck: sequence gap detected by Origin; re-draining un-acked entries from expected"
            );
            delegate.clear_engine_in_flight().await;
        }
        AckStatus::Rejected { reason } => {
            // Terminal failure: per the wire contract this insert "will never
            // apply". Unlike `Fenced` and `Gap`, both of which are recoverable
            // by re-sending, there is nothing to retry — leaving it in flight
            // would stall the queue behind an insert Origin has permanently
            // refused. Retiring it DOES drop the write, so it is logged at
            // ERROR with Origin's reason rather than lost silently.
            tracing::error!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                reason = %reason,
                "SpatialInsertAck: Origin permanently rejected this insert; \
                 dropping it — the write is LOST and will not retry"
            );
            delegate.ack_spatial_insert_in_flight(ack.batch_id).await;
        }
    }
}

pub(super) async fn handle_spatial_delete_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<nodedb_types::sync::wire::SpatialDeleteAckMsg>(
        client,
        frame,
        UNDECODABLE_ACK,
    )
    .await
    else {
        return;
    };
    tracing::debug!(
        collection = %ack.collection,
        field = %ack.field,
        doc_id = %ack.doc_id,
        batch_id = ack.batch_id,
        accepted = ack.accepted,
        "SpatialDeleteAck received from Origin"
    );
    match &ack.status {
        AckStatus::Applied | AckStatus::Duplicate => {
            let stream_id = stream_id_for(EngineKind::Spatial, &ack.collection);
            delegate.record_stream_ack(stream_id, ack.applied_seq).await;
            // Delete-on-ack: remove the in-flight record and delete the durable entry.
            delegate.ack_spatial_delete_in_flight(ack.batch_id).await;
        }
        AckStatus::Accepted => {
            // Provisional admission, not a terminal outcome: the entry
            // stays in flight until Origin reports whether it applied.
        }
        AckStatus::Fenced => {
            tracing::error!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                "SpatialDeleteAck: producer fenced by Origin; halting push"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                expected,
                applied_seq = ack.applied_seq,
                "SpatialDeleteAck: sequence gap detected by Origin; re-draining un-acked entries from expected"
            );
            delegate.clear_engine_in_flight().await;
        }
        AckStatus::Rejected { reason } => {
            // Terminal failure: per the wire contract this delete "will never
            // apply". Unlike `Fenced` and `Gap`, both of which are recoverable
            // by re-sending, there is nothing to retry — leaving it in flight
            // would stall the queue behind a delete Origin has permanently
            // refused. Retiring it DOES drop the write, so it is logged at
            // ERROR with Origin's reason rather than lost silently.
            tracing::error!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                reason = %reason,
                "SpatialDeleteAck: Origin permanently rejected this delete; \
                 dropping it — the write is LOST and will not retry"
            );
            delegate.ack_spatial_delete_in_flight(ack.batch_id).await;
        }
    }
}

pub(super) async fn handle_timeseries_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) =
        decode_body::<nodedb_types::sync::wire::TimeseriesAckMsg>(client, frame, UNDECODABLE_ACK)
            .await
    else {
        return;
    };
    match &ack.status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = &ack.status {
                tracing::error!(collection = %ack.collection, batch_id = ack.batch_id, %reason,
                    "Origin rejected timeseries batch; retirement requires its consumed frontier");
            }
            let applied_seq = ack.applied_seq;
            if let Err(error) = delegate
                .acknowledge_timeseries_batch(ack.batch_id, &ack.collection, applied_seq)
                .await
            {
                tracing::error!(collection = %ack.collection, batch_id = ack.batch_id, %error,
                    "timeseries ACK retirement failed; correlation retained and push halted");
                client.set_fenced();
            }
        }
        AckStatus::Accepted => {}
        AckStatus::Fenced => {
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(collection = %ack.collection, batch_id = ack.batch_id, expected,
                "timeseries sequence gap; durable entries retry in order");
            delegate.clear_engine_in_flight().await;
        }
    }
}
