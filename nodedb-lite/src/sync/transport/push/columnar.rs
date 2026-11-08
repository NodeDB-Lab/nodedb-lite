//! Columnar insert push — delete-on-ack model.
//!
//! On successful send the durable entry is NOT deleted; instead the batch_id →
//! durable_key mapping is recorded in-flight. The durable entry is deleted only
//! when Origin sends a ColumnarInsertAck (Applied or Duplicate). A crash or
//! disconnect before ack leaves the durable entry intact so it is re-sent on
//! reconnect; Origin's idempotent gate deduplicates re-sent batches.

use std::ops::ControlFlow;
use std::sync::Arc;

use futures::SinkExt;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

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
    // The instance's own identity, not its Loro peer id: Origin dedups these
    // entries by `lite_id`, and a peer id both names a different thing and
    // changes under a collision rotation, which would split one producer's
    // stream in two.
    let lite_id = delegate.sync_identity().lite_id;
    let producer_id = client.producer_id().await;
    let epoch = client.accepted_epoch().await;

    let pending = match delegate.pending_columnar_batches().await {
        Ok(pending) => pending,
        Err(error) => {
            tracing::error!(%error, "columnar pending read failed; delivery stopped");
            return ControlFlow::Break(());
        }
    };
    for (durable_key, mut batch) in pending {
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        // Announce the collection's schema before its first data frame so
        // Origin registers a lite-only collection rather than dropping the
        // insert for an unknown collection.
        if super::control::ensure_collection_announced(client, delegate, sink, &batch.collection)
            .await
            .is_break()
        {
            return ControlFlow::Break(());
        }
        let rows_msgpack = match batch
            .rows
            .iter()
            .map(zerompk::to_msgpack_vec)
            .collect::<Result<Vec<_>, _>>()
        {
            Ok(rows) => rows,
            Err(error) => {
                tracing::error!(%error, batch_id = batch.batch_id, "columnar rows encode failed; pending batch retained and push halted");
                client.set_fenced();
                return ControlFlow::Break(());
            }
        };

        let seq = batch.seq;

        let mut msg = nodedb_types::sync::wire::ColumnarInsertMsg {
            lite_id: lite_id.clone(),
            collection: batch.collection.clone(),
            rows: rows_msgpack,
            batch_id: batch.batch_id,
            schema_bytes: batch.schema_bytes.clone(),
            producer_id,
            epoch,
            seq,
        };

        let Some(preencoded) = SyncFrame::try_encode(SyncMessageType::ColumnarInsert, &msg) else {
            tracing::error!(
                batch_id = batch.batch_id,
                "columnar frame preencode failed; pending batch retained and push halted"
            );
            client.set_fenced();
            return ControlFlow::Break(());
        };
        match delegate
            .stamp_columnar_batch(&durable_key, &mut batch)
            .await
        {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                tracing::error!(%error, "columnar sequence stamp failed; delivery stopped");
                return ControlFlow::Break(());
            }
        }
        let frame = if msg.seq == batch.seq {
            preencoded
        } else {
            msg.seq = batch.seq;
            let Some(frame) = SyncFrame::try_encode(SyncMessageType::ColumnarInsert, &msg) else {
                tracing::error!(
                    batch_id = batch.batch_id,
                    "stamped columnar frame encode failed; pending entry retained and push halted"
                );
                client.set_fenced();
                return ControlFlow::Break(());
            };
            frame
        };
        if let Err(error) = delegate.mark_columnar_batch_in_flight(&batch).await {
            tracing::error!(%error, "columnar in-flight registration failed; delivery stopped");
            return ControlFlow::Break(());
        }
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        if let Err(e) = send_binary(sink, frame).await {
            delegate.clear_engine_in_flight().await;
            tracing::warn!(
                collection = %batch.collection,
                batch_id = batch.batch_id,
                error = %e,
                "ColumnarInsert send failed; durable entry retained for re-send on reconnect"
            );
            return ControlFlow::Break(());
        }
        tracing::debug!(
            collection = %batch.collection,
            batch_id = batch.batch_id,
            rows = msg.rows.len(),
            "sent ColumnarInsert to Origin; awaiting ack before deleting durable entry"
        );
    }
    ControlFlow::Continue(())
}

#[cfg(test)]
#[path = "remaining_stream_tests.rs"]
mod tests;
