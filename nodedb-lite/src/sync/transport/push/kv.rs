//! KV write push.
//!
//! Sends each pending KV write as a `KvPushMsg`, in queue order. A write
//! gets its stream seq on first send, and the seq is persisted before the
//! frame goes out, so a re-send after a reconnect carries the same seq and
//! Origin applies it once.

use std::ops::ControlFlow;
use std::sync::Arc;

use futures::SinkExt;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use nodedb_types::sync::wire::{KvPushMsg, SyncFrame, SyncMessageType};

use super::send::send_binary;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

pub(super) async fn push<S>(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    sink: &Arc<Mutex<S>>,
) -> ControlFlow<()>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    let pending = match delegate.pending_kv_writes().await {
        Ok(pending) => pending,
        Err(e) => {
            tracing::error!(
                error = %e,
                "KvPush: reading the KV outbound queue failed; KV writes wait for the next tick"
            );
            return ControlFlow::Continue(());
        }
    };
    if pending.is_empty() {
        return ControlFlow::Continue(());
    }

    // The instance's own identity, not its Loro peer id: Origin dedups by
    // `lite_id`, and a peer id changes under a collision rotation.
    let lite_id = delegate.sync_identity().lite_id;
    let producer_id = client.producer_id().await;
    let epoch = client.accepted_epoch().await;

    for (durable_key, mut entry) in pending {
        let batch_id = entry.batch_id;
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        // Announce the collection's schema before its first write, so a
        // Lite-only KV collection exists on Origin before its rows land.
        if super::control::ensure_collection_announced(client, delegate, sink, &entry.collection)
            .await
            .is_break()
        {
            return ControlFlow::Break(());
        }
        let mut msg = KvPushMsg {
            lite_id: lite_id.clone(),
            collection: entry.collection.clone(),
            key: entry.key.clone(),
            op: entry.op.to_wire(),
            batch_id,
            producer_id,
            epoch,
            seq: entry.seq,
        };
        let Some(preencoded) = SyncFrame::try_encode(SyncMessageType::KvPush, &msg) else {
            tracing::error!(
                batch_id,
                "KV frame preencode failed; pending write retained and push halted"
            );
            client.set_fenced();
            return ControlFlow::Break(());
        };
        match delegate.stamp_kv_write(&durable_key, &mut entry).await {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                tracing::error!(%error, "KV sequence stamp failed; delivery stopped");
                return ControlFlow::Break(());
            }
        }
        let frame = if msg.seq == entry.seq {
            preencoded
        } else {
            msg.seq = entry.seq;
            let Some(frame) = SyncFrame::try_encode(SyncMessageType::KvPush, &msg) else {
                tracing::error!(
                    batch_id,
                    "stamped KV frame encode failed; pending entry retained and push halted"
                );
                client.set_fenced();
                return ControlFlow::Break(());
            };
            frame
        };
        if let Err(error) = delegate.mark_kv_write_in_flight(&entry).await {
            tracing::error!(%error, "KV in-flight registration failed; delivery stopped");
            return ControlFlow::Break(());
        }
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        if let Err(e) = send_binary(sink, frame).await {
            delegate.clear_engine_in_flight().await;
            tracing::warn!(
                collection = %entry.collection,
                batch_id,
                error = %e,
                "KvPush send failed; the write stays queued for re-send on reconnect"
            );
            return ControlFlow::Break(());
        }
        // The durable entry stays until Origin's ack names this batch id.

        tracing::debug!(
            collection = %entry.collection,
            batch_id,
            seq = entry.seq,
            "sent KvPush to Origin; awaiting ack"
        );
    }
    ControlFlow::Continue(())
}
