//! Inbound frame dispatch table.
//!
//! `dispatch_frame` fans each frame from Origin out to per-message-type
//! handlers on `SyncClient` and `SyncDelegate`. The frame read loop lives in
//! `receive`. Every body decodes through `inbound_body::decode_body`, which
//! logs an undecodable body. Each arm then takes the action the message's
//! role needs.
//!
//! CRDT delta acks and rejects live in `dispatch_delta`. Engine-level ack
//! dispatch (with AckStatus handling) lives in `dispatch_acks`, spatial
//! acks in `dispatch_spatial`, and KV acks in `dispatch_kv`. Array reject
//! and push-window pong handling lives in `dispatch_array`. Collection schema answers, stale-incarnation rejects,
//! and the token refresh hint live in `dispatch_schema`. Shape snapshots and
//! collection resyncs apply their rows in `dispatch_snapshot`.

use std::sync::Arc;

use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

use super::dispatch_acks;
use super::dispatch_array;
use super::dispatch_snapshot;
use super::inbound_body::decode_body;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

/// Dispatch a single incoming frame to the appropriate handler.
pub(super) async fn dispatch_frame(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    match frame.msg_type {
        SyncMessageType::DeltaAck => {
            super::dispatch_delta::handle_delta_ack(client, delegate, frame).await;
        }
        SyncMessageType::RowPush => {
            // Server-originated row post-image (SQL DML on Origin, or a
            // DDL-managed system row). Applied locally; never echoed back.
            // Origin does not send an undecodable one again. One whose
            // leading fields name a definition family is refused by family,
            // and Origin resends the family's full set. Any other one names
            // no row, so every held document shape is resynced instead.
            let msg = match decode_body::<nodedb_types::sync::wire::RowPushMsg>(
                client,
                frame,
                "row not applied; its definition family or every held document shape is resynced",
            )
            .await
            {
                Ok(msg) => msg,
                Err(error) => {
                    if let Some(family) = client
                        .refuse_undecodable_definition_push(&frame.body, &error.to_string())
                        .await
                    {
                        tracing::warn!(
                            family,
                            "admin notice RowPush did not decode; refusing it so Origin resends \
                             the family's full set"
                        );
                        return;
                    }
                    let shapes = client.request_row_push_resync().await;
                    tracing::warn!(
                        shapes = ?shapes,
                        "RowPush did not decode; resyncing every held document shape"
                    );
                    return;
                }
            };
            // Origin's client→server writes are protected by sync_admit
            // (producer/epoch/seq); this is the symmetric gate for the
            // server→client direction, without which a re-delivered or
            // out-of-order RowPush resurrects a deleted row.
            if client
                .admit_row_push(msg.peer_id, &msg.collection, msg.sequence)
                .await
                && let Err(e) = delegate.apply_remote_row(&msg).await
            {
                // The refusal goes back to Origin as a `RowPushReject` on
                // the next push tick.
                tracing::error!(
                    collection = %msg.collection,
                    doc = %msg.document_id,
                    sequence = msg.sequence,
                    error = %e,
                    "RowPush refused; row not applied, refusal queued for Origin"
                );
                client.queue_row_push_reject(&msg, &e).await;
            }
        }
        SyncMessageType::ResyncRequest => {
            // Origin is requesting us to re-sync. Log; the push loop re-sends
            // from the requested mutation ID on the next tick.
            if let Ok(msg) = decode_body::<nodedb_types::sync::wire::ResyncRequestMsg>(
                client,
                frame,
                "re-sync request ignored",
            )
            .await
            {
                tracing::warn!(
                    reason = ?msg.reason,
                    from_mutation_id = msg.from_mutation_id,
                    collection = %msg.collection,
                    "Origin requested re-sync"
                );
            }
        }
        SyncMessageType::DeltaReject => {
            super::dispatch_delta::handle_delta_reject(client, delegate, frame).await;
        }
        SyncMessageType::TokenRefreshAck => {
            match decode_body::<nodedb_types::sync::wire::TokenRefreshAckMsg>(
                client,
                frame,
                "token refresh counts as failed and retries after its backoff",
            )
            .await
            {
                Ok(ack) => client.handle_token_refresh_ack(&ack).await,
                Err(_) => client.handle_undecodable_token_refresh_ack().await,
            }
        }
        SyncMessageType::ShapeSnapshot => {
            match decode_body::<nodedb_types::sync::wire::ShapeSnapshotMsg>(
                client,
                frame,
                "every unanswered shape subscribe and resync goes out again after its backoff",
            )
            .await
            {
                Ok(snapshot) => {
                    dispatch_snapshot::apply_shape_snapshot(client, delegate, &snapshot).await;
                    client.handle_shape_snapshot(&snapshot).await;
                    client.shape_subscribe_answered(&snapshot.shape_id).await;
                }
                Err(_) => dispatch_snapshot::retry_unanswered_snapshot_reads(client).await,
            }
        }
        SyncMessageType::ShapeSnapshotReject => {
            match decode_body::<nodedb_types::sync::wire::ShapeSnapshotRejectMsg>(
                client,
                frame,
                "every unanswered shape subscribe and resync goes out again after its backoff",
            )
            .await
            {
                Ok(reject) => {
                    let outcome = client
                        .handle_shape_snapshot_reject(&reject, crate::runtime::now_millis())
                        .await;
                    if outcome == crate::sync::client::ShapeRejectOutcome::Dropped {
                        super::dispatch_purge::persist_shape_set(client, delegate).await;
                    }
                }
                Err(_) => dispatch_snapshot::retry_unanswered_snapshot_reads(client).await,
            }
        }
        SyncMessageType::CollectionResync => {
            if let Ok(resync) = decode_body::<nodedb_types::sync::wire::CollectionResyncMsg>(
                client,
                frame,
                "collection resync not applied",
            )
            .await
            {
                dispatch_snapshot::apply_collection_resync(delegate, &resync).await;
                client.handle_collection_resync(&resync).await;
            }
        }
        SyncMessageType::ShapeDelta => {
            // A skipped delta leaves an LSN gap. The next delta of the shape
            // shows it, and Lite asks Origin for a re-sync.
            if let Ok(delta) = decode_body::<nodedb_types::sync::wire::ShapeDeltaMsg>(
                client,
                frame,
                "delta not imported; the next delta of the shape shows the gap",
            )
            .await
            {
                client.metrics().record_received();
                // A gap owes Origin a resync of the shape. The push loop
                // sends it on its next tick: the dispatch path does not own
                // the sink.
                if client
                    .check_sequence_gap(&delta.shape_id, delta.lsn)
                    .await
                    .is_some()
                {
                    tracing::warn!(
                        shape_id = %delta.shape_id,
                        "requesting re-sync due to sequence gap"
                    );
                }
                let imported = if delta.delta.is_empty() {
                    Ok(())
                } else {
                    delegate
                        .import_remote(&delta.collection, &delta.delta, &delta.row_intervals)
                        .await
                };
                match imported {
                    Ok(()) => client.handle_shape_delta(&delta).await,
                    // The delta stays unacknowledged. Origin's resync brings the collection back.
                    Err(error) => {
                        let queued = client.request_import_resync(&delta).await;
                        tracing::warn!(
                            shape_id = %delta.shape_id,
                            collection = %delta.collection,
                            lsn = delta.lsn,
                            resync_queued = queued,
                            %error,
                            "remote delta import failed; requesting a collection resync"
                        );
                    }
                }
            }
        }
        SyncMessageType::VectorClockSync => {
            if let Ok(clock_msg) = decode_body::<nodedb_types::sync::wire::VectorClockSyncMsg>(
                client,
                frame,
                "clock not advanced",
            )
            .await
            {
                client.handle_clock_sync(&clock_msg).await;
            }
        }
        SyncMessageType::DefinitionSync => {
            if let Ok(msg) = decode_body::<nodedb_types::sync::wire::DefinitionSyncMsg>(
                client,
                frame,
                "definition not imported",
            )
            .await
            {
                delegate.import_definition(&msg).await;
            }
        }
        SyncMessageType::CollectionSchema => {
            super::dispatch_schema::handle_collection_schema(client, delegate, frame).await;
        }
        SyncMessageType::CollectionPurged => {
            // A purge that is not applied, undecodable or failed, is replayed
            // from Origin's purge log at the next handshake: the persisted
            // watermark is below it.
            if let Ok(purge) = decode_body::<nodedb_types::sync::wire::CollectionPurgedMsg>(
                client,
                frame,
                "purge not applied; the next handshake replays it",
            )
            .await
                && let Err(error) =
                    super::dispatch_purge::apply_collection_purged(client, delegate, &purge).await
            {
                tracing::error!(%error, "CollectionPurged not applied");
            }
        }
        SyncMessageType::DatabaseResync => {
            if let Ok(resync) = decode_body::<nodedb_types::sync::wire::DatabaseResyncMsg>(
                client,
                frame,
                "database resync not applied",
            )
            .await
                && let Err(error) =
                    super::dispatch_purge::apply_database_resync(client, delegate, &resync).await
            {
                tracing::error!(%error, "DatabaseResync not applied");
            }
        }
        SyncMessageType::CollectionSchemaReject => {
            super::dispatch_schema::handle_collection_schema_reject(client, frame).await;
        }
        SyncMessageType::TokenRefreshRequired => {
            super::dispatch_schema::handle_token_refresh_required(client, frame).await;
        }
        // An undecodable array frame is not applied and not acked. It names
        // no array, so every array's catch-up mark holds and every array
        // catches up from it.
        SyncMessageType::ArrayDelta => {
            match decode_body::<nodedb_types::sync::wire::ArrayDeltaMsg>(
                client,
                frame,
                "array delta not applied; every array catches up from its held mark",
            )
            .await
            {
                Ok(msg) => {
                    if let Some(ack) = delegate.handle_array_delta(&msg).await {
                        client.set_pending_array_ack(ack).await;
                    }
                }
                Err(_) => dispatch_array::catch_up_after_undecodable_frame(client, delegate).await,
            }
        }
        SyncMessageType::ArrayDeltaBatch => {
            match decode_body::<nodedb_types::sync::wire::ArrayDeltaBatchMsg>(
                client,
                frame,
                "array delta batch not applied; every array catches up from its held mark",
            )
            .await
            {
                Ok(msg) => {
                    if let Some(ack) = delegate.handle_array_delta_batch(&msg).await {
                        client.set_pending_array_ack(ack).await;
                    }
                }
                Err(_) => dispatch_array::catch_up_after_undecodable_frame(client, delegate).await,
            }
        }
        SyncMessageType::ArraySnapshot => {
            // Origin's catch-up server sends the header first, then the
            // chunks, on this ordered stream.
            match decode_body::<nodedb_types::sync::wire::ArraySnapshotMsg>(
                client,
                frame,
                "array snapshot header not applied; every array catches up from its held mark",
            )
            .await
            {
                Ok(msg) => delegate.handle_array_snapshot(&msg).await,
                Err(_) => dispatch_array::catch_up_after_undecodable_frame(client, delegate).await,
            }
        }
        SyncMessageType::ArraySnapshotChunk => {
            // The ack for the last chunk carries the snapshot HLC, which
            // advances Origin's GC frontier for this replica.
            match decode_body::<nodedb_types::sync::wire::ArraySnapshotChunkMsg>(
                client,
                frame,
                "array snapshot chunk not applied; every array catches up from its held mark",
            )
            .await
            {
                Ok(msg) => {
                    if let Some(ack) = delegate.handle_array_snapshot_chunk(&msg).await {
                        client.set_pending_array_ack(ack).await;
                    }
                }
                Err(_) => dispatch_array::catch_up_after_undecodable_frame(client, delegate).await,
            }
        }
        SyncMessageType::ArrayReject => {
            super::dispatch_array::handle_array_reject(client, delegate, frame).await;
        }
        SyncMessageType::ArrayAdvisoryRefused => {
            super::dispatch_array::handle_array_advisory_refused(client, delegate, frame).await;
        }
        SyncMessageType::ArrayCatchupComplete => {
            super::dispatch_array::handle_array_catchup_complete(client, delegate, frame).await;
        }
        SyncMessageType::ColumnarInsertAck => {
            dispatch_acks::handle_columnar_insert_ack(client, delegate, frame).await;
        }
        SyncMessageType::ColumnarDeleteAck => {
            dispatch_acks::handle_columnar_delete_ack(client, delegate, frame).await;
        }
        SyncMessageType::VectorInsertAck => {
            dispatch_acks::handle_vector_insert_ack(client, delegate, frame).await;
        }
        SyncMessageType::VectorDeleteAck => {
            dispatch_acks::handle_vector_delete_ack(client, delegate, frame).await;
        }
        SyncMessageType::FtsIndexAck => {
            dispatch_acks::handle_fts_index_ack(client, delegate, frame).await;
        }
        SyncMessageType::FtsDeleteAck => {
            dispatch_acks::handle_fts_delete_ack(client, delegate, frame).await;
        }
        SyncMessageType::SpatialInsertAck => {
            super::dispatch_spatial::handle_spatial_insert_ack(client, delegate, frame).await;
        }
        SyncMessageType::SpatialDeleteAck => {
            super::dispatch_spatial::handle_spatial_delete_ack(client, delegate, frame).await;
        }
        SyncMessageType::TimeseriesAck => {
            dispatch_acks::handle_timeseries_ack(client, delegate, frame).await;
        }
        SyncMessageType::KvPushAck => {
            super::dispatch_kv::handle_kv_push_ack(client, delegate, frame).await;
        }
        SyncMessageType::PingPong => {
            super::dispatch_array::handle_ping_pong(client, delegate, frame).await;
        }
        // Types Lite has no handler for: client-to-server frames, a second
        // handshake ack, and server frames Lite does not act on. Origin logs
        // an unhandled type at warn and keeps the session, so Lite does too.
        SyncMessageType::Handshake
        | SyncMessageType::HandshakeAck
        | SyncMessageType::DeltaPush
        | SyncMessageType::RowPushReject
        | SyncMessageType::ShapeSubscribe
        | SyncMessageType::ShapeUnsubscribe
        | SyncMessageType::TimeseriesPush
        | SyncMessageType::Throttle
        | SyncMessageType::TokenRefresh
        | SyncMessageType::PresenceUpdate
        | SyncMessageType::PresenceBroadcast
        | SyncMessageType::PresenceLeave
        | SyncMessageType::ArraySchema
        | SyncMessageType::ArrayAck
        | SyncMessageType::ArrayCatchupRequest
        | SyncMessageType::ArrayOpResults
        | SyncMessageType::ColumnarInsert
        | SyncMessageType::ColumnarDelete
        | SyncMessageType::VectorInsert
        | SyncMessageType::VectorDelete
        | SyncMessageType::FtsIndex
        | SyncMessageType::FtsDelete
        | SyncMessageType::SpatialInsert
        | SyncMessageType::SpatialDelete
        | SyncMessageType::KvPush => warn_unhandled(frame),
        // `SyncMessageType` is `#[non_exhaustive]`, so a match outside its
        // crate needs this arm. A type added later is unhandled the same way.
        _ => warn_unhandled(frame),
    }
}

/// Log a frame of a type Lite does not handle. The session stays open.
fn warn_unhandled(frame: &SyncFrame) {
    tracing::warn!(
        msg_type = ?frame.msg_type,
        msg_type_code = frame.msg_type as u8,
        frame_len = frame.body.len(),
        "unhandled sync message type from Origin; frame ignored"
    );
}

#[cfg(test)]
#[path = "dispatch_auth_tests.rs"]
mod auth_tests;
