//! `SpatialInsertAck` and `SpatialDeleteAck` dispatch.
//!
//! - `Applied` / `Duplicate`: when Origin's frontier consumes the entry's
//!   `seq` (`applied_seq >= entry.seq`), the durable entry retires and the
//!   stream frontier advances.
//! - `Rejected`: when Origin consumed the operation's seq (`applied_seq >=
//!   entry.seq`), the entry retires, the stream frontier advances, and the
//!   refusal reaches the application as a compensation event. When Origin did
//!   not consume the seq (`applied_seq < entry.seq`), or if durable
//!   retirement errors, the entry stays pending and the producer is fenced
//!   without advancing the stream frontier or emitting a compensation event.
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

async fn inspect_in_flight(
    delegate: &Arc<dyn SyncDelegate>,
    op: SpatialOp,
    batch_id: u64,
) -> Result<Option<(String, u64, u64)>, crate::error::LiteError> {
    match op {
        SpatialOp::Insert => Ok(delegate
            .in_flight_spatial_insert(batch_id)
            .await?
            .map(|entry| (entry.collection, entry.batch_id, entry.seq))),
        SpatialOp::Delete => Ok(delegate
            .in_flight_spatial_delete(batch_id)
            .await?
            .map(|entry| (entry.collection, entry.batch_id, entry.seq))),
    }
}

async fn apply_spatial_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    ack: SpatialAck<'_>,
) {
    let label = ack.op.label();
    match ack.status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            let (entry_collection, entry_batch_id, entry_seq) = match inspect_in_flight(
                delegate,
                ack.op,
                ack.batch_id,
            )
            .await
            {
                Ok(Some(entry)) => entry,
                Ok(None) => return,
                Err(error) => {
                    tracing::error!(
                        collection = %ack.collection,
                        batch_id = ack.batch_id,
                        applied_seq = ack.applied_seq,
                        %error,
                        "{label}: inspecting in-flight spatial operation failed; retaining entry and halting push"
                    );
                    client.set_fenced();
                    return;
                }
            };
            if entry_collection != ack.collection || entry_batch_id != ack.batch_id {
                tracing::error!(
                    collection = %ack.collection,
                    expected_collection = %entry_collection,
                    batch_id = ack.batch_id,
                    expected_batch_id = entry_batch_id,
                    "{label}: Origin ack contradicts in-flight spatial operation; retaining entry and halting push"
                );
                client.set_fenced();
                return;
            }
            if entry_seq == 0 || ack.applied_seq < entry_seq {
                tracing::error!(
                    collection = %ack.collection,
                    batch_id = ack.batch_id,
                    applied_seq = ack.applied_seq,
                    entry_seq,
                    "{label}: Origin frontier does not consume pending spatial operation; retaining entry and halting push"
                );
                client.set_fenced();
                return;
            }
            // Delete-on-ack: retire the durable entry before removing the in-flight record.
            let retired = match ack.op {
                SpatialOp::Insert => delegate.ack_spatial_insert_in_flight(ack.batch_id).await,
                SpatialOp::Delete => delegate.ack_spatial_delete_in_flight(ack.batch_id).await,
            };
            if let Err(error) = retired {
                tracing::error!(
                    collection = %ack.collection,
                    batch_id = ack.batch_id,
                    applied_seq = ack.applied_seq,
                    %error,
                    "{label}: retiring spatial operation failed; retaining entry and halting push"
                );
                client.set_fenced();
                return;
            }
            let stream_id = stream_id_for(EngineKind::Spatial, ack.collection);
            delegate.record_stream_ack(stream_id, ack.applied_seq).await;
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
                client.pause_if_auth_rejected(reason).await;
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

#[cfg(test)]
#[path = "dispatch_spatial_tests.rs"]
mod tests;
