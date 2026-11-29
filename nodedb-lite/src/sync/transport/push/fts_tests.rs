use super::test_support::{RecordingSink, fixture};
use super::*;
use crate::sync::{PUSH_DRAIN_LIMIT, SyncConfig};
use crate::{LiteConfig, NodeDbLite};
use nodedb_types::Namespace;
use nodedb_types::sync::wire::{AckStatus, FtsIndexAckMsg};

#[tokio::test]
async fn frames_preserve_index_delete_index_order() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "same", vec![("body".into(), "alpha".into())])
        .unwrap();
    queue.stage_delete("docs", "same").unwrap();
    queue
        .stage_index("docs", "same", vec![("body".into(), "beta".into())])
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.fts_frames(),
        vec![
            (SyncMessageType::FtsIndex, 1, 1),
            (SyncMessageType::FtsDelete, 2, 2),
            (SyncMessageType::FtsIndex, 3, 3),
        ]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn bounded_in_flight_prefix_blocks_later_delete() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    for index in 0..PUSH_DRAIN_LIMIT {
        queue
            .stage_index(
                "docs",
                &index.to_string(),
                vec![("body".into(), "alpha".into())],
            )
            .unwrap();
    }
    queue.stage_delete("docs", "same").unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let frames = sink.lock().await.fts_frames();
    assert_eq!(frames.len(), PUSH_DRAIN_LIMIT);
    assert!(
        frames
            .iter()
            .all(|(kind, _, _)| *kind == SyncMessageType::FtsIndex)
    );
    delegate
        .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
        .await
        .unwrap();
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let frames = sink.lock().await.fts_frames();
    assert_eq!(frames.len(), PUSH_DRAIN_LIMIT + 1);
    assert_eq!(frames.last().unwrap().0, SyncMessageType::FtsDelete);
    db.shutdown().await;
}

#[tokio::test]
async fn ack_during_send_flush_retires_pre_registered_operation() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    queue.stage_delete("docs", "one").unwrap();
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(sink.lock().await.fts_frames().len(), 2);
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
    db.shutdown().await;
}

#[tokio::test]
async fn send_error_retains_stable_sequence_for_reconnect() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    let mut recording = RecordingSink::new();
    recording.reject_send = true;
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_break());
    queue.clear_in_flight().await;
    let pending = delegate.pending_fts_operations().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].seq(), 1);
    sink.lock().await.reject_send = false;
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.fts_frames(),
        vec![(SyncMessageType::FtsIndex, 1, 1)]
    );
    db.shutdown().await;
}

/// A missing grant or a missing collection consumes the operation's seq on
/// Origin. Lite retires it, reports the refusal, keeps the session open, and
/// sends the next operation at the next seq.
#[tokio::test]
async fn a_grant_or_collection_refusal_retires_the_operation_and_reports_it() {
    use nodedb_types::sync::violation::ViolationType;

    for violation in [
        ViolationType::PermissionDenied,
        ViolationType::CollectionNotFound {
            collection: "docs".into(),
        },
    ] {
        let (db, client, delegate) = fixture().await;
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&events);
        client.set_compensation_handler(Arc::new(move |event: crate::sync::CompensationEvent| {
            recorded.lock().unwrap().push(event);
        }));
        let queue = db.fts_outbound.as_ref().unwrap();
        queue
            .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
            .unwrap();
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        assert!(push(&client, &delegate, &sink).await.is_continue());
        let reason = violation.to_string();
        let frame = SyncFrame::try_encode(
            SyncMessageType::FtsIndexAck,
            &FtsIndexAckMsg {
                collection: "docs".into(),
                doc_id: "one".into(),
                batch_id: 1,
                accepted: false,
                reject_reason: Some(reason.clone()),
                applied_seq: 1,
                status: AckStatus::Rejected { reason },
            },
        )
        .unwrap();
        crate::sync::transport::dispatch::dispatch_frame(&client, &delegate, &frame).await;
        assert!(!client.is_fenced(), "{violation:?}");
        assert_eq!(queue.pending_index_count().await.unwrap(), 0);
        let stream_id = nodedb_types::sync::wire::stream_id_for(
            nodedb_types::sync::wire::EngineKind::Fts,
            "docs",
        );
        assert_eq!(db.stream_seq.last_acked(stream_id).await, 1);
        {
            let events = events.lock().unwrap();
            assert_eq!(events.len(), 1, "{violation:?}");
            assert_eq!(events[0].engine, nodedb_types::sync::wire::EngineKind::Fts);
            assert_eq!(events[0].document_id, "one");
            assert_eq!(events[0].hint, violation.to_compensation_hint());
        }

        queue
            .stage_index("docs", "two", vec![("body".into(), "beta".into())])
            .unwrap();
        assert!(push(&client, &delegate, &sink).await.is_continue());
        assert_eq!(
            sink.lock().await.fts_frames().last(),
            Some(&(SyncMessageType::FtsIndex, 2, 2))
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn nonconsuming_terminal_ack_preserves_pending_operation_and_halts_push() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let frame = SyncFrame::try_encode(
        SyncMessageType::FtsIndexAck,
        &FtsIndexAckMsg {
            collection: "docs".into(),
            doc_id: "one".into(),
            batch_id: 1,
            accepted: false,
            reject_reason: None,
            applied_seq: 0,
            status: AckStatus::Rejected {
                reason: "unconsumed refusal".into(),
            },
        },
    )
    .unwrap();
    crate::sync::transport::dispatch_acks::handle_fts_index_ack(&client, &delegate, &frame).await;
    assert!(client.is_fenced());
    let stream_id =
        nodedb_types::sync::wire::stream_id_for(nodedb_types::sync::wire::EngineKind::Fts, "docs");
    assert_eq!(db.stream_seq.last_assigned(stream_id).await, 1);
    assert_eq!(db.stream_seq.last_acked(stream_id).await, 0);

    assert_eq!(queue.pending_index_count().await.unwrap(), 1);
    queue.clear_in_flight().await;
    let operation = delegate
        .pending_fts_operations()
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(operation.seq(), 1);
    db.shutdown().await;
}

#[tokio::test]
async fn sequence_storage_rejection_stops_before_later_frames() {
    use crate::sync::outbound::vector::test_storage::InterruptedStorage;
    use std::sync::atomic::Ordering;

    let storage = InterruptedStorage::new().await;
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
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    queue.stage_delete("docs", "one").unwrap();
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    queue.flush_staging().await.unwrap();
    db.storage.mode.store(1, Ordering::SeqCst);
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(sink.lock().await.frames.is_empty());
    let operations = queue.drain_operations(2).await.unwrap();
    assert_eq!(operations.len(), 2);
    assert!(operations.iter().all(|operation| operation.seq() == 0));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.fts_frames(),
        vec![
            (SyncMessageType::FtsIndex, 1, 1),
            (SyncMessageType::FtsDelete, 2, 2),
        ]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn pending_decode_error_preserves_record_and_sends_no_later_frames() {
    use crate::storage::engine::StorageEngine;

    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    queue.stage_delete("docs", "one").unwrap();
    let operation = queue.drain_operations(1).await.unwrap().pop().unwrap();
    let invalid = b"malformed fts pending";
    db.storage
        .put(operation.namespace(), operation.durable_key(), invalid)
        .await
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(sink.lock().await.frames.is_empty());
    assert_eq!(queue.pending_index_count().await.unwrap(), 1);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
    assert_eq!(
        db.storage
            .get(operation.namespace(), operation.durable_key())
            .await
            .unwrap()
            .unwrap(),
        invalid
    );
    db.shutdown().await;
}

#[tokio::test]
async fn terminal_ack_storage_rejection_keeps_in_flight_ownership_for_retry() {
    use crate::sync::outbound::vector::test_storage::InterruptedStorage;
    use std::sync::atomic::Ordering;

    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    db.storage.mode.store(1, Ordering::SeqCst);
    assert!(
        delegate
            .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
            .await
            .is_err()
    );
    assert_eq!(queue.pending_index_count().await.unwrap(), 1);
    assert!(queue.drain_operations(1).await.unwrap().is_empty());
    delegate
        .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
        .await
        .unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    delegate
        .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
        .await
        .unwrap();
    db.shutdown().await;
}

#[tokio::test]
async fn immediate_nonconsuming_ack_stops_before_stamping_next_operation() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    queue.stage_delete("docs", "one").unwrap();
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    recording.ack_client = Some(client.clone());
    recording.applied_override = Some(0);
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(client.is_fenced());
    assert_eq!(
        sink.lock().await.fts_frames(),
        vec![(SyncMessageType::FtsIndex, 1, 1)]
    );
    queue.clear_in_flight().await;
    let operations = queue.drain_operations(2).await.unwrap();
    assert_eq!(operations[0].seq(), 1);
    assert_eq!(operations[1].seq(), 0);
    db.shutdown().await;
}

#[tokio::test]
async fn private_source_reservation_blocks_later_operations_until_abort() {
    let (db, client, delegate) = fixture().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue.stage_delete("docs", "prefix").unwrap();
    let prepared = queue
        .prepare_document_entries(
            "docs",
            &[("private".into(), vec![("body".into(), "private".into())])],
        )
        .await
        .unwrap();
    queue.stage_delete("docs", "later").unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.fts_frames(),
        vec![(SyncMessageType::FtsDelete, 1, 1)]
    );
    drop(prepared);
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.fts_frames(),
        vec![
            (SyncMessageType::FtsDelete, 1, 1),
            (SyncMessageType::FtsDelete, 3, 2),
        ]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn ack_statuses_preserve_or_consume_the_exact_operation() {
    for status in [
        AckStatus::Applied,
        AckStatus::Duplicate,
        AckStatus::Rejected {
            reason: "deterministic refusal".into(),
        },
        AckStatus::Accepted,
        AckStatus::Gap { expected: 1 },
        AckStatus::Fenced,
    ] {
        let (db, client, delegate) = fixture().await;
        let queue = db.fts_outbound.as_ref().unwrap();
        queue
            .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
            .unwrap();
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        assert!(push(&client, &delegate, &sink).await.is_continue());
        let consumed = matches!(
            &status,
            AckStatus::Applied | AckStatus::Duplicate | AckStatus::Rejected { .. }
        );
        let gap = matches!(&status, AckStatus::Gap { .. });
        let fenced = matches!(&status, AckStatus::Fenced);
        let frame = SyncFrame::try_encode(
            SyncMessageType::FtsIndexAck,
            &FtsIndexAckMsg {
                collection: "docs".into(),
                doc_id: "one".into(),
                batch_id: 1,
                accepted: consumed,
                reject_reason: None,
                applied_seq: 1,
                status,
            },
        )
        .unwrap();
        crate::sync::transport::dispatch_acks::handle_fts_index_ack(&client, &delegate, &frame)
            .await;
        assert_eq!(
            queue.pending_index_count().await.unwrap(),
            u64::from(!consumed)
        );
        assert_eq!(client.is_fenced(), fenced);
        assert_eq!(
            queue.drain_operations(1).await.unwrap().len(),
            usize::from(gap)
        );
        db.shutdown().await;
    }
}
