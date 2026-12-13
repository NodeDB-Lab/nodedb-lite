// SPDX-License-Identifier: Apache-2.0

use std::sync::atomic::Ordering;

use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::sync::violation::ViolationType;
use nodedb_types::sync::wire::SyncMessageType;

use super::*;
use crate::storage::engine::StorageEngine;
use crate::sync::outbound::vector::test_storage::InterruptedStorage;
use crate::sync::{CompensationEvent, SyncConfig};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

async fn fixture<S: StorageEngine>(
    storage: S,
) -> (Arc<NodeDbLite<S>>, Arc<SyncClient>, Arc<dyn SyncDelegate>) {
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    (db, client, delegate)
}

fn record_compensations(client: &SyncClient) -> Arc<std::sync::Mutex<Vec<CompensationEvent>>> {
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    let sink = Arc::clone(&events);
    client.set_compensation_handler(Arc::new(move |event: CompensationEvent| {
        sink.lock().unwrap().push(event);
    }));
    events
}

async fn stage_and_mark_op<S: StorageEngine>(
    db: &NodeDbLite<S>,
    delegate: &Arc<dyn SyncDelegate>,
    op: SpatialOp,
    collection: &str,
    doc_id: &str,
) -> (u64, u64) {
    let queue = db.spatial_outbound.as_ref().unwrap();
    let stream_id = stream_id_for(EngineKind::Spatial, collection);
    match op {
        SpatialOp::Insert => {
            queue.stage_insert(
                collection,
                "loc",
                doc_id,
                &SridGeometry::wgs84(Geometry::point(1.0, 2.0)),
            );
            queue.flush_staging().await.unwrap();
            let (key, mut entry) = delegate.pending_spatial_inserts().await.pop().unwrap();
            entry.seq = delegate.next_stream_seq(stream_id).await.unwrap();
            delegate
                .persist_spatial_insert_seq(&key, &entry)
                .await
                .unwrap();
            delegate
                .mark_spatial_insert_in_flight(entry.batch_id, key)
                .await;
            (entry.batch_id, entry.seq)
        }
        SpatialOp::Delete => {
            queue.stage_delete(collection, "loc", doc_id);
            queue.flush_staging().await.unwrap();
            let (key, mut entry) = delegate.pending_spatial_deletes().await.pop().unwrap();
            entry.seq = delegate.next_stream_seq(stream_id).await.unwrap();
            delegate
                .persist_spatial_delete_seq(&key, &entry)
                .await
                .unwrap();
            delegate
                .mark_spatial_delete_in_flight(entry.batch_id, key)
                .await;
            (entry.batch_id, entry.seq)
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn dispatch_spatial_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    op: SpatialOp,
    collection: &str,
    doc_id: &str,
    batch_id: u64,
    applied_seq: u64,
    status: AckStatus,
) {
    let reject_reason = match &status {
        AckStatus::Rejected { reason } => Some(reason.clone()),
        _ => None,
    };
    let accepted = matches!(status, AckStatus::Applied | AckStatus::Duplicate);
    match op {
        SpatialOp::Insert => {
            let frame = SyncFrame::try_encode(
                SyncMessageType::SpatialInsertAck,
                &SpatialInsertAckMsg {
                    collection: collection.into(),
                    field: "loc".into(),
                    doc_id: doc_id.into(),
                    batch_id,
                    accepted,
                    reject_reason,
                    applied_seq,
                    status,
                },
            )
            .unwrap();
            handle_spatial_insert_ack(client, delegate, &frame).await;
        }
        SpatialOp::Delete => {
            let frame = SyncFrame::try_encode(
                SyncMessageType::SpatialDeleteAck,
                &SpatialDeleteAckMsg {
                    collection: collection.into(),
                    field: "loc".into(),
                    doc_id: doc_id.into(),
                    batch_id,
                    accepted,
                    reject_reason,
                    applied_seq,
                    status,
                },
            )
            .unwrap();
            handle_spatial_delete_ack(client, delegate, &frame).await;
        }
    }
}

async fn assert_retained_in_flight<S: StorageEngine>(
    db: &NodeDbLite<S>,
    delegate: &Arc<dyn SyncDelegate>,
    op: SpatialOp,
    batch_id: u64,
    expected_count: u64,
) {
    let queue = db.spatial_outbound.as_ref().unwrap();
    match op {
        SpatialOp::Insert => {
            assert_eq!(queue.pending_insert_count().await.unwrap(), expected_count);
            assert!(
                delegate
                    .in_flight_spatial_insert(batch_id)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        SpatialOp::Delete => {
            assert_eq!(queue.pending_delete_count().await.unwrap(), expected_count);
            assert!(
                delegate
                    .in_flight_spatial_delete(batch_id)
                    .await
                    .unwrap()
                    .is_some()
            );
        }
    }
}

async fn assert_retired_and_cleared<S: StorageEngine>(
    db: &NodeDbLite<S>,
    delegate: &Arc<dyn SyncDelegate>,
    op: SpatialOp,
    batch_id: u64,
) {
    let queue = db.spatial_outbound.as_ref().unwrap();
    match op {
        SpatialOp::Insert => {
            assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
            assert!(
                delegate
                    .in_flight_spatial_insert(batch_id)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
        SpatialOp::Delete => {
            assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
            assert!(
                delegate
                    .in_flight_spatial_delete(batch_id)
                    .await
                    .unwrap()
                    .is_none()
            );
        }
    }
}

#[tokio::test]
async fn non_consuming_spatial_rejection_fences_and_retains_entry() {
    for op in [SpatialOp::Insert, SpatialOp::Delete] {
        let (db, client, delegate) =
            fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
        let events = record_compensations(&client);
        let (batch_id, seq) = stage_and_mark_op(&db, &delegate, op, "places", "p1").await;
        assert_eq!(seq, 1);

        dispatch_spatial_ack(
            &client,
            &delegate,
            op,
            "places",
            "p1",
            batch_id,
            0,
            AckStatus::Rejected {
                reason: ViolationType::PermissionDenied.to_string(),
            },
        )
        .await;

        assert!(client.is_fenced());
        assert!(events.lock().unwrap().is_empty());
        let stream_id = stream_id_for(EngineKind::Spatial, "places");
        assert_eq!(db.stream_seq.last_acked(stream_id).await, 0);
        assert_retained_in_flight(&db, &delegate, op, batch_id, 1).await;
        db.shutdown().await;
    }
}

#[tokio::test]
async fn stale_frontier_rejection_below_entry_seq_fences_and_retains_entry() {
    for op in [SpatialOp::Insert, SpatialOp::Delete] {
        let (db, client, delegate) =
            fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
        let events = record_compensations(&client);
        let (first_id, first_seq) = stage_and_mark_op(&db, &delegate, op, "places", "p1").await;
        assert_eq!(first_seq, 1);
        dispatch_spatial_ack(
            &client,
            &delegate,
            op,
            "places",
            "p1",
            first_id,
            first_seq,
            AckStatus::Applied,
        )
        .await;

        let (second_id, second_seq) = stage_and_mark_op(&db, &delegate, op, "places", "p2").await;
        assert_eq!(second_seq, 2);
        dispatch_spatial_ack(
            &client,
            &delegate,
            op,
            "places",
            "p2",
            second_id,
            1,
            AckStatus::Rejected {
                reason: ViolationType::PermissionDenied.to_string(),
            },
        )
        .await;

        assert!(client.is_fenced());
        assert!(events.lock().unwrap().is_empty());
        let stream_id = stream_id_for(EngineKind::Spatial, "places");
        assert_eq!(db.stream_seq.last_acked(stream_id).await, 1);
        assert_retained_in_flight(&db, &delegate, op, second_id, 1).await;
        db.shutdown().await;
    }
}

#[tokio::test]
async fn consuming_spatial_rejection_retires_advances_frontier_and_fires_compensation() {
    let violation = ViolationType::PermissionDenied;
    for op in [SpatialOp::Insert, SpatialOp::Delete] {
        let (db, client, delegate) =
            fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
        let events = record_compensations(&client);
        let (batch_id, seq) = stage_and_mark_op(&db, &delegate, op, "places", "p1").await;
        assert_eq!(seq, 1);

        dispatch_spatial_ack(
            &client,
            &delegate,
            op,
            "places",
            "p1",
            batch_id,
            seq,
            AckStatus::Rejected {
                reason: violation.to_string(),
            },
        )
        .await;

        assert!(!client.is_fenced());
        let stream_id = stream_id_for(EngineKind::Spatial, "places");
        assert_eq!(db.stream_seq.last_acked(stream_id).await, seq);
        assert_retired_and_cleared(&db, &delegate, op, batch_id).await;
        {
            let recorded = events.lock().unwrap();
            assert_eq!(recorded.len(), 1);
            assert_eq!(recorded[0].engine, EngineKind::Spatial);
            assert_eq!(recorded[0].mutation_id, batch_id);
            assert_eq!(recorded[0].collection, "places");
            assert_eq!(recorded[0].document_id, "p1");
            assert_eq!(recorded[0].hint, violation.to_compensation_hint());
        }
        db.shutdown().await;
    }
}

#[tokio::test]
async fn spatial_retirement_error_fences_without_advancing_frontier_or_firing_compensation() {
    for op in [SpatialOp::Insert, SpatialOp::Delete] {
        let (db, client, delegate) = fixture(InterruptedStorage::new().await).await;
        let events = record_compensations(&client);
        let (batch_id, seq) = stage_and_mark_op(&db, &delegate, op, "places", "p1").await;

        db.storage.mode.store(1, Ordering::SeqCst);
        dispatch_spatial_ack(
            &client,
            &delegate,
            op,
            "places",
            "p1",
            batch_id,
            seq,
            AckStatus::Rejected {
                reason: ViolationType::PermissionDenied.to_string(),
            },
        )
        .await;

        assert!(client.is_fenced());
        assert!(events.lock().unwrap().is_empty());
        let stream_id = stream_id_for(EngineKind::Spatial, "places");
        assert_eq!(db.stream_seq.last_acked(stream_id).await, 0);
        assert_retained_in_flight(&db, &delegate, op, batch_id, 1).await;
        db.shutdown().await;
    }
}

#[tokio::test]
async fn consuming_spatial_token_expired_rejection_pauses_push_for_auth() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    let (batch_id, seq) =
        stage_and_mark_op(&db, &delegate, SpatialOp::Insert, "places", "p1").await;

    dispatch_spatial_ack(
        &client,
        &delegate,
        SpatialOp::Insert,
        "places",
        "p1",
        batch_id,
        seq,
        AckStatus::Rejected {
            reason: ViolationType::TokenExpired.to_string(),
        },
    )
    .await;

    assert!(!client.is_fenced());
    assert!(client.is_push_paused_for_auth().await);
    db.shutdown().await;
}
