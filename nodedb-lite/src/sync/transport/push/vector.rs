// SPDX-License-Identifier: Apache-2.0

//! Ordered vector delivery. Durable entries remain until their terminal ACK commits.

use std::ops::ControlFlow;
use std::sync::Arc;

use futures::SinkExt;
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

use super::send::send_binary;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;
use crate::sync::outbound::vector::PendingVectorOperation;

pub(super) async fn push<S>(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    sink: &Arc<Mutex<S>>,
) -> ControlFlow<()>
where
    S: SinkExt<Message> + Unpin,
    S::Error: std::fmt::Display,
{
    let operations = match delegate.pending_vector_operations().await {
        Ok(operations) => operations,
        Err(error) => {
            tracing::error!(%error, "vector pending read failed; delivery stopped with entries retained");
            return ControlFlow::Break(());
        }
    };
    let lite_id = delegate.sync_identity().lite_id;
    let producer_id = client.producer_id().await;
    let epoch = client.accepted_epoch().await;

    for mut operation in operations {
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        super::control::ensure_collection_announced(client, delegate, sink, operation.collection())
            .await?;
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        match delegate.stamp_vector_operation(&mut operation).await {
            Ok(true) => {}
            Ok(false) => continue,
            Err(error) => {
                tracing::error!(%error, "vector sequence stamp failed; delivery stopped with entries retained");
                return ControlFlow::Break(());
            }
        }
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        let Some(frame) = encode_operation(&operation, &lite_id, producer_id, epoch) else {
            tracing::error!(
                collection = operation.collection(),
                batch_id = operation.batch_id(),
                "vector frame encode failed; delivery stopped with entry retained"
            );
            return ControlFlow::Break(());
        };
        if let Err(error) = delegate.mark_vector_operation_in_flight(&operation).await {
            tracing::error!(%error, "vector in-flight registration failed; delivery stopped with entry retained");
            return ControlFlow::Break(());
        }
        if client.is_fenced() {
            return ControlFlow::Break(());
        }
        if let Err(error) = send_binary(sink, frame).await {
            tracing::warn!(
                collection = operation.collection(), batch_id = operation.batch_id(), %error,
                "vector send failed; durable entry retained for reconnect"
            );
            return ControlFlow::Break(());
        }
    }
    ControlFlow::Continue(())
}

fn encode_operation(
    operation: &PendingVectorOperation,
    lite_id: &str,
    producer_id: u64,
    epoch: u64,
) -> Option<SyncFrame> {
    match operation {
        PendingVectorOperation::Insert { entry, .. } => SyncFrame::try_encode(
            SyncMessageType::VectorInsert,
            &nodedb_types::sync::wire::VectorInsertMsg {
                lite_id: lite_id.to_owned(),
                collection: entry.collection.clone(),
                id: entry.id.clone(),
                vector: entry.vector.clone(),
                dim: entry.dim,
                field_name: entry.field_name.clone(),
                batch_id: entry.batch_id,
                producer_id,
                epoch,
                seq: entry.seq,
            },
        ),
        PendingVectorOperation::Delete { entry, .. } => SyncFrame::try_encode(
            SyncMessageType::VectorDelete,
            &nodedb_types::sync::wire::VectorDeleteMsg {
                lite_id: lite_id.to_owned(),
                collection: entry.collection.clone(),
                id: entry.id.clone(),
                field_name: entry.field_name.clone(),
                batch_id: entry.batch_id,
                producer_id,
                epoch,
                seq: entry.seq,
            },
        ),
    }
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "vector_lifecycle_tests.rs"]
mod lifecycle_tests;
