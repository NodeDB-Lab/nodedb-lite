//! Columnar insert and delete push — delete-on-ack model.
//!
//! On successful send the durable entry is NOT deleted; instead the batch_id →
//! durable_key mapping is recorded in-flight. The durable entry is deleted only
//! when Origin sends a ColumnarInsertAck or ColumnarDeleteAck (Applied,
//! Duplicate, or a consumed Rejected). A crash or disconnect before ack leaves
//! the durable entry intact so it is re-sent on reconnect; Origin's idempotent
//! gate deduplicates re-sent entries.
//!
//! Inserts and deletes of one collection share one sequence stream, so the
//! queue order is the order Origin applies them in.

use std::ops::ControlFlow;
use std::sync::Arc;

use futures::SinkExt;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use nodedb_types::sync::wire::{
    ColumnarDeleteMsg, ColumnarDeleteOp, ColumnarInsertMsg, SyncFrame, SyncMessageType,
};

use super::send::send_binary;
use crate::error::LiteError;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;
use crate::sync::outbound::columnar::{PendingColumnarDeleteOp, PendingColumnarEntry};
use crate::sync::outbound::durable_queue::PendingPayload;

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
    let identity = ProducerIdentity {
        lite_id: delegate.sync_identity().lite_id,
        producer_id: client.producer_id().await,
        epoch: client.accepted_epoch().await,
    };

    let pending = match delegate.pending_columnar_batches().await {
        Ok(pending) => pending,
        Err(error) => {
            tracing::error!(%error, "columnar pending read failed; delivery stopped");
            return ControlFlow::Break(());
        }
    };
    for (durable_key, mut entry) in pending {
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        let batch_id = PendingPayload::batch_id(&entry);
        // Announce the collection's schema before its first data frame so
        // Origin registers a lite-only collection rather than dropping the
        // entry for an unknown collection.
        if super::control::ensure_collection_announced(
            client,
            delegate,
            sink,
            PendingPayload::collection(&entry),
        )
        .await
        .is_break()
        {
            return ControlFlow::Break(());
        }
        let mut msg = match ColumnarFrame::build(&entry, &identity) {
            Ok(msg) => msg,
            Err(error) => {
                tracing::error!(%error, batch_id, "columnar entry encode failed; pending entry retained and push halted");
                client.set_fenced();
                return ControlFlow::Break(());
            }
        };

        let Some(preencoded) = msg.encode() else {
            tracing::error!(
                batch_id,
                "columnar frame preencode failed; pending entry retained and push halted"
            );
            client.set_fenced();
            return ControlFlow::Break(());
        };
        match delegate
            .stamp_columnar_batch(&durable_key, &mut entry)
            .await
        {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                tracing::error!(%error, "columnar sequence stamp failed; delivery stopped");
                return ControlFlow::Break(());
            }
        }
        let stamped_seq = PendingPayload::seq(&entry);
        let frame = if msg.seq() == stamped_seq {
            preencoded
        } else {
            msg.set_seq(stamped_seq);
            let Some(frame) = msg.encode() else {
                tracing::error!(
                    batch_id,
                    "stamped columnar frame encode failed; pending entry retained and push halted"
                );
                client.set_fenced();
                return ControlFlow::Break(());
            };
            frame
        };
        if let Err(error) = delegate.mark_columnar_batch_in_flight(&entry).await {
            tracing::error!(%error, "columnar in-flight registration failed; delivery stopped");
            return ControlFlow::Break(());
        }
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        if let Err(e) = send_binary(sink, frame).await {
            delegate.clear_engine_in_flight().await;
            tracing::warn!(
                collection = %PendingPayload::collection(&entry),
                batch_id,
                frame = msg.label(),
                error = %e,
                "columnar send failed; durable entry retained for re-send on reconnect"
            );
            return ControlFlow::Break(());
        }
        tracing::debug!(
            collection = %PendingPayload::collection(&entry),
            batch_id,
            frame = msg.label(),
            items = msg.items(),
            "sent columnar frame to Origin; awaiting ack before deleting durable entry"
        );
    }
    ControlFlow::Continue(())
}

/// The producer fields every columnar frame carries.
struct ProducerIdentity {
    lite_id: String,
    producer_id: u64,
    epoch: u64,
}

/// The wire message for one pending columnar entry.
enum ColumnarFrame {
    Insert(ColumnarInsertMsg),
    Delete(ColumnarDeleteMsg),
}

impl ColumnarFrame {
    /// Build the wire message. Rows and keys encode to MessagePack here.
    fn build(entry: &PendingColumnarEntry, identity: &ProducerIdentity) -> Result<Self, LiteError> {
        let seq = PendingPayload::seq(entry);
        match entry {
            PendingColumnarEntry::Insert(batch) => {
                let rows = batch
                    .rows
                    .iter()
                    .map(zerompk::to_msgpack_vec)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| LiteError::Serialization {
                        detail: format!("columnar row encode: {error}"),
                    })?;
                Ok(Self::Insert(ColumnarInsertMsg {
                    lite_id: identity.lite_id.clone(),
                    collection: batch.collection.clone(),
                    rows,
                    batch_id: batch.batch_id,
                    schema_bytes: batch.schema_bytes.clone(),
                    producer_id: identity.producer_id,
                    epoch: identity.epoch,
                    seq,
                }))
            }
            PendingColumnarEntry::Delete(delete) => {
                let op = match &delete.op {
                    PendingColumnarDeleteOp::Keys(keys) => ColumnarDeleteOp::Keys {
                        pks: keys
                            .iter()
                            .map(zerompk::to_msgpack_vec)
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(|error| LiteError::Serialization {
                                detail: format!("columnar delete key encode: {error}"),
                            })?,
                    },
                    PendingColumnarDeleteOp::Truncate { erase_history } => {
                        ColumnarDeleteOp::Truncate {
                            erase_history: *erase_history,
                        }
                    }
                };
                Ok(Self::Delete(ColumnarDeleteMsg {
                    lite_id: identity.lite_id.clone(),
                    collection: delete.collection.clone(),
                    op,
                    batch_id: delete.batch_id,
                    producer_id: identity.producer_id,
                    epoch: identity.epoch,
                    seq,
                }))
            }
        }
    }

    fn seq(&self) -> u64 {
        match self {
            Self::Insert(msg) => msg.seq,
            Self::Delete(msg) => msg.seq,
        }
    }

    fn set_seq(&mut self, seq: u64) {
        match self {
            Self::Insert(msg) => msg.seq = seq,
            Self::Delete(msg) => msg.seq = seq,
        }
    }

    fn encode(&self) -> Option<SyncFrame> {
        match self {
            Self::Insert(msg) => SyncFrame::try_encode(SyncMessageType::ColumnarInsert, msg),
            Self::Delete(msg) => SyncFrame::try_encode(SyncMessageType::ColumnarDelete, msg),
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::Insert(_) => "ColumnarInsert",
            Self::Delete(_) => "ColumnarDelete",
        }
    }

    /// Rows for an insert, keys for a delete. A truncate counts as one.
    fn items(&self) -> usize {
        match self {
            Self::Insert(msg) => msg.rows.len(),
            Self::Delete(msg) => match &msg.op {
                ColumnarDeleteOp::Keys { pks } => pks.len(),
                ColumnarDeleteOp::Truncate { .. } => 1,
            },
        }
    }
}

#[cfg(test)]
#[path = "remaining_stream_tests.rs"]
mod tests;
