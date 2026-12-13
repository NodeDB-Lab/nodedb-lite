//! Engine-level ack dispatch helpers — called from `dispatch_frame`.
//!
//! Each function handles one ack message type, applies `AckStatus` handling
//! (frontier-advance on Applied/Duplicate, fenced-flag on Fenced, warn on Gap),
//! then calls the appropriate `delegate.acknowledge_*` method.
//!
//! A `Rejected` ack names a write Origin refused for good, for example on a
//! missing grant or a missing collection. Origin consumed its seq, so the
//! write retires at the ack's frontier like an applied one. Once it retires,
//! the refusal reaches the application as a compensation event. A rejection
//! whose frontier does not consume the write retires nothing and halts push.
//!
//! An ack whose body does not decode names no entry. Nothing is retired and
//! nothing is fenced. The entry stays in flight until reconnect, which
//! clears the in-flight set and re-sends it.
//!
//! The spatial acks live in `dispatch_spatial`.

use std::sync::Arc;

use nodedb_types::sync::wire::{AckStatus, EngineKind, SyncFrame};

use super::inbound_body::decode_body;
use crate::sync::client::{EngineRejection, SyncClient};
use crate::sync::delegate::SyncDelegate;

/// What Lite does with an engine ack whose body does not decode.
const UNDECODABLE_ACK: &str = "the entry stays in flight until reconnect";

/// The fields of one engine ack that its handling reads.
#[derive(Clone, Copy)]
struct EngineAck<'a> {
    batch_id: u64,
    collection: &'a str,
    /// The document the write names. Empty for a batch of rows.
    document_id: &'a str,
    applied_seq: u64,
    status: &'a AckStatus,
}

impl EngineAck<'_> {
    /// Report a retired `Rejected` ack to the application and pause push on auth refusal.
    async fn surface_rejection(&self, client: &SyncClient, engine: EngineKind) {
        if let AckStatus::Rejected { reason } = self.status {
            client.surface_engine_rejection(EngineRejection {
                engine,
                batch_id: self.batch_id,
                collection: self.collection,
                document_id: self.document_id,
                reason,
            });
            client.pause_if_auth_rejected(reason).await;
        }
    }
}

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
        EngineAck {
            batch_id: ack.batch_id,
            collection: &ack.collection,
            document_id: "",
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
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
        EngineAck {
            batch_id: ack.batch_id,
            collection: &ack.collection,
            document_id: "",
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
    )
    .await;
}

/// Apply one columnar ACK. Inserts and deletes share one durable queue and
/// one sequence stream, so both ACK kinds retire through the same path.
async fn handle_columnar_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    ack: EngineAck<'_>,
) {
    let EngineAck {
        batch_id,
        collection,
        applied_seq,
        status,
        ..
    } = ack;
    match status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = status {
                tracing::error!(collection, batch_id, %reason,
                    "Origin rejected columnar entry; retirement requires its consumed frontier");
            }
            match delegate
                .acknowledge_columnar_batch(batch_id, collection, applied_seq)
                .await
            {
                Ok(()) => ack.surface_rejection(client, EngineKind::Columnar).await,
                Err(error) => {
                    tracing::error!(collection, batch_id, %error,
                        "columnar ACK retirement failed; correlation retained and push halted");
                    client.set_fenced();
                }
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
        EngineAck {
            batch_id: ack.batch_id,
            collection: &ack.collection,
            document_id: &ack.id,
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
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
        EngineAck {
            batch_id: ack.batch_id,
            collection: &ack.collection,
            document_id: &ack.id,
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
    )
    .await;
}

async fn handle_vector_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    namespace: nodedb_types::Namespace,
    ack: EngineAck<'_>,
) {
    let EngineAck {
        batch_id,
        collection,
        applied_seq,
        status,
        ..
    } = ack;
    match status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = status {
                tracing::error!(collection, batch_id, %reason, "Origin permanently rejected vector operation");
            }
            match delegate
                .acknowledge_vector_operation(namespace, batch_id, collection, applied_seq)
                .await
            {
                Ok(()) => ack.surface_rejection(client, EngineKind::Vector).await,
                Err(error) => {
                    tracing::error!(collection, batch_id, applied_seq, %error,
                        "vector ACK retirement failed; pending bytes retained and push halted");
                    client.set_fenced();
                }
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
        EngineAck {
            batch_id: ack.batch_id,
            collection: &ack.collection,
            document_id: &ack.doc_id,
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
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
        EngineAck {
            batch_id: ack.batch_id,
            collection: &ack.collection,
            document_id: &ack.doc_id,
            applied_seq: ack.applied_seq,
            status: &ack.status,
        },
    )
    .await;
}

async fn handle_fts_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    namespace: nodedb_types::Namespace,
    ack: EngineAck<'_>,
) {
    let EngineAck {
        batch_id,
        collection,
        applied_seq,
        status,
        ..
    } = ack;
    match status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = status {
                tracing::error!(collection, batch_id, %reason, "Origin permanently rejected fts operation");
            }
            match delegate
                .acknowledge_fts_operation(namespace, batch_id, collection, applied_seq)
                .await
            {
                Ok(()) => ack.surface_rejection(client, EngineKind::Fts).await,
                Err(error) => {
                    tracing::error!(collection, batch_id, applied_seq, %error,
                        "fts ACK retirement failed; pending bytes retained and push halted");
                    client.set_fenced();
                }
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
    let engine_ack = EngineAck {
        batch_id: ack.batch_id,
        collection: &ack.collection,
        document_id: "",
        applied_seq: ack.applied_seq,
        status: &ack.status,
    };
    match &ack.status {
        AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. } => {
            if let AckStatus::Rejected { reason } = &ack.status {
                tracing::error!(collection = %ack.collection, batch_id = ack.batch_id, %reason,
                    "Origin rejected timeseries batch; retirement requires its consumed frontier");
            }
            match delegate
                .acknowledge_timeseries_batch(ack.batch_id, &ack.collection, ack.applied_seq)
                .await
            {
                Ok(()) => {
                    engine_ack
                        .surface_rejection(client, EngineKind::Timeseries)
                        .await;
                }
                Err(error) => {
                    tracing::error!(collection = %ack.collection, batch_id = ack.batch_id, %error,
                        "timeseries ACK retirement failed; correlation retained and push halted");
                    client.set_fenced();
                }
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
