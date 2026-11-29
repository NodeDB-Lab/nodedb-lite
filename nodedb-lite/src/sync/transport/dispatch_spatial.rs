//! `SpatialInsertAck` and `SpatialDeleteAck` dispatch.
//!
//! - `Applied` / `Duplicate`: the operation is on Origin. The stream frontier
//!   advances and the durable entry retires.
//! - `Rejected`: Origin consumed the operation's seq and refused it for good,
//!   for example on a missing grant or a missing collection. The frontier
//!   advances, the entry retires, and the refusal reaches the application
//!   as a compensation event.
//! - `Accepted`: provisional. The entry stays in flight.
//! - `Fenced`: this producer is fenced, and the push halts.
//! - `Gap`: Origin expects an earlier seq. Every in-flight entry is re-sent.

use std::sync::Arc;

use nodedb_types::sync::wire::{
    AckStatus, EngineKind, SpatialDeleteAckMsg, SpatialInsertAckMsg, SyncFrame, stream_id_for,
};

use super::inbound_body::decode_body;
use crate::sync::client::{EngineRejection, SyncClient};
use crate::sync::delegate::SyncDelegate;

/// What Lite does with a spatial ack whose body does not decode.
const UNDECODABLE_ACK: &str = "the entry stays in flight until reconnect";

/// The spatial operation an ack answers.
#[derive(Clone, Copy)]
enum SpatialOp {
    Insert,
    Delete,
}

impl SpatialOp {
    fn label(self) -> &'static str {
        match self {
            Self::Insert => "SpatialInsertAck",
            Self::Delete => "SpatialDeleteAck",
        }
    }
}

/// The fields of one spatial ack that its handling reads.
struct SpatialAck<'a> {
    op: SpatialOp,
    collection: &'a str,
    doc_id: &'a str,
    batch_id: u64,
    applied_seq: u64,
    status: &'a AckStatus,
}

pub(super) async fn handle_spatial_insert_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<SpatialInsertAckMsg>(client, frame, UNDECODABLE_ACK).await else {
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
    apply_spatial_ack(
        client,
        delegate,
        SpatialAck {
            op: SpatialOp::Insert,
            collection: &ack.collection,
            doc_id: &ack.doc_id,
            batch_id: ack.batch_id,
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
    )
    .await;
}

pub(super) async fn handle_spatial_delete_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<SpatialDeleteAckMsg>(client, frame, UNDECODABLE_ACK).await else {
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
    apply_spatial_ack(
        client,
        delegate,
        SpatialAck {
            op: SpatialOp::Delete,
            collection: &ack.collection,
            doc_id: &ack.doc_id,
            batch_id: ack.batch_id,
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
    )
    .await;
}

async fn apply_spatial_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    ack: SpatialAck<'_>,
) {
    let label = ack.op.label();
    match ack.status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            let stream_id = stream_id_for(EngineKind::Spatial, ack.collection);
            delegate.record_stream_ack(stream_id, ack.applied_seq).await;
            // Delete-on-ack: remove the in-flight record and the durable entry.
            match ack.op {
                SpatialOp::Insert => delegate.ack_spatial_insert_in_flight(ack.batch_id).await,
                SpatialOp::Delete => delegate.ack_spatial_delete_in_flight(ack.batch_id).await,
            }
            if let AckStatus::Rejected { reason } = ack.status {
                // The write will never apply. Retiring it drops it, so the
                // refusal is logged and reported rather than lost.
                tracing::error!(
                    collection = %ack.collection,
                    batch_id = ack.batch_id,
                    applied_seq = ack.applied_seq,
                    %reason,
                    "{label}: Origin refused this spatial operation for good; it is retired"
                );
                client.surface_engine_rejection(EngineRejection {
                    engine: EngineKind::Spatial,
                    batch_id: ack.batch_id,
                    collection: ack.collection,
                    document_id: ack.doc_id,
                    reason,
                });
            }
        }
        AckStatus::Accepted => {
            // Provisional admission, not a terminal outcome: the entry
            // stays in flight until Origin reports whether it applied.
        }
        AckStatus::Fenced => {
            tracing::error!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                "{label}: producer fenced by Origin; halting push"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                expected,
                applied_seq = ack.applied_seq,
                "{label}: sequence gap detected by Origin; re-draining un-acked entries from expected"
            );
            delegate.clear_engine_in_flight().await;
        }
    }
}
