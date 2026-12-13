//! `KvPushAck` dispatch: Origin's answer to one `KvPush`.
//!
//! - `Applied` / `Duplicate`: the write is on Origin. The stream frontier
//!   advances and the write is retired.
//! - `Accepted`: provisional. The write stays in flight.
//! - `Fenced`: this producer is fenced, and the push halts.
//! - `Gap`: Origin expects an earlier seq. Every in-flight write is re-sent
//!   from the oldest, and Origin drops the ones it already applied.
//! - `Rejected`: Origin refused the write for good, for example on a missing
//!   grant or a missing collection. Retire only when Origin's durable
//!   frontier consumes the exact write. The retired refusal reaches the
//!   application as a compensation event. An unconsumed rejection retains
//!   pending data and halts push.
//!
//! A write Origin refused on its content and had consumed earlier answers
//! `Duplicate`, and retires as one.

use std::sync::Arc;

use nodedb_types::sync::wire::{AckStatus, EngineKind, KvPushAckMsg, SyncFrame};

use super::inbound_body::decode_body;
use crate::sync::client::{EngineRejection, SyncClient};
use crate::sync::delegate::SyncDelegate;

pub(super) async fn handle_kv_push_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) =
        decode_body::<KvPushAckMsg>(client, frame, "the write stays in flight until reconnect")
            .await
    else {
        return;
    };
    apply_kv_push_ack(client, delegate, &ack).await;
}

/// Apply one decoded `KvPushAck`.
pub(super) async fn apply_kv_push_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    ack: &KvPushAckMsg,
) {
    tracing::debug!(
        collection = %ack.collection,
        batch_id = ack.batch_id,
        status = ?ack.status,
        "KvPushAck received from Origin"
    );
    match &ack.status {
        AckStatus::Applied | AckStatus::Duplicate => {
            retire(client, delegate, ack).await;
        }
        AckStatus::Accepted => {
            // Provisional admission, not a final outcome: the write stays
            // in flight until Origin reports whether it applied.
        }
        AckStatus::Fenced => {
            tracing::error!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                "KvPushAck: producer fenced by Origin; halting push"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            tracing::warn!(
                collection = %ack.collection,
                batch_id = ack.batch_id,
                expected,
                applied_seq = ack.applied_seq,
                "KvPushAck: sequence gap detected by Origin; re-sending un-acked writes"
            );
            delegate.clear_engine_in_flight().await;
        }
        AckStatus::Rejected { reason } => {
            let key = String::from_utf8_lossy(&ack.key);
            tracing::error!(
                collection = %ack.collection,
                %key,
                batch_id = ack.batch_id,
                reason = %reason,
                "Origin rejected KV write; retirement requires its consumed frontier"
            );
            if retire(client, delegate, ack).await {
                client.surface_engine_rejection(EngineRejection {
                    engine: EngineKind::Kv,
                    batch_id: ack.batch_id,
                    collection: &ack.collection,
                    document_id: &key,
                    reason,
                });
                client.pause_if_auth_rejected(reason).await;
            }
        }
    }
}

/// Retire the write `ack` answers at its frontier. Returns whether it
/// retired. A failed retirement fences the push.
async fn retire(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    ack: &KvPushAckMsg,
) -> bool {
    let Err(e) = delegate
        .retire_kv_write(ack.batch_id, &ack.collection, ack.applied_seq)
        .await
    else {
        return true;
    };
    client.set_fenced();
    // The durable entry survives, so the write is re-sent after the next
    // reconnect and Origin answers it as a duplicate.
    tracing::error!(
        collection = %ack.collection,
        batch_id = ack.batch_id,
        error = %e,
        "KvPushAck: retiring the acknowledged write failed; it is re-sent on reconnect"
    );
    false
}
