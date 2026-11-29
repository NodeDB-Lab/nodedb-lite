use super::*;
use nodedb_types::sync::wire::{
    AckStatus, ColumnarDeleteAckMsg, ColumnarInsertAckMsg, KvPushAckMsg, TimeseriesAckMsg,
};

async fn enqueue(db: &NodeDbLite<PagedbStorageMem>, kind: EngineKind) {
    match kind {
        EngineKind::Columnar => db
            .columnar_outbound
            .as_ref()
            .unwrap()
            .enqueue_row("rows", vec![Value::Integer(7)], vec![])
            .await
            .unwrap(),
        EngineKind::Timeseries => enqueue_timeseries(db, "rows").await,
        EngineKind::Kv => db
            .kv_outbound
            .as_ref()
            .unwrap()
            .enqueue(&PendingKvWrite::new("rows", b"key", PendingKvOp::Delete))
            .await
            .unwrap(),
        _ => unreachable!("test engine"),
    }
}

async fn push_kind(
    kind: EngineKind,
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    sink: &Arc<Mutex<RecordingSink>>,
) -> ControlFlow<()> {
    match kind {
        EngineKind::Columnar => push(client, delegate, sink).await,
        EngineKind::Timeseries => {
            super::super::super::timeseries::push(client, delegate, sink).await
        }
        EngineKind::Kv => super::super::super::kv::push(client, delegate, sink).await,
        _ => unreachable!("test engine"),
    }
}

async fn count(db: &NodeDbLite<PagedbStorageMem>, kind: EngineKind) -> u64 {
    match kind {
        EngineKind::Columnar => db.columnar_outbound.as_ref().unwrap().len().await.unwrap(),
        EngineKind::Timeseries => db
            .timeseries_outbound
            .as_ref()
            .unwrap()
            .len()
            .await
            .unwrap(),
        EngineKind::Kv => db
            .kv_outbound
            .as_ref()
            .unwrap()
            .pending_count()
            .await
            .unwrap(),
        _ => unreachable!("test engine"),
    }
}

async fn reject(
    kind: EngineKind,
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    applied_seq: u64,
) {
    let status = AckStatus::Rejected {
        reason: "row refused".into(),
    };
    match kind {
        EngineKind::Columnar => {
            let frame = SyncFrame::try_encode(
                SyncMessageType::ColumnarInsertAck,
                &ColumnarInsertAckMsg {
                    collection: "rows".into(),
                    batch_id: 1,
                    accepted: 0,
                    rejected: 1,
                    reject_reason: Some("row refused".into()),
                    applied_seq,
                    status,
                },
            )
            .unwrap();
            crate::sync::transport::dispatch_acks::handle_columnar_insert_ack(
                client, delegate, &frame,
            )
            .await;
        }
        EngineKind::Timeseries => {
            let frame = SyncFrame::try_encode(
                SyncMessageType::TimeseriesAck,
                &TimeseriesAckMsg {
                    collection: "rows".into(),
                    batch_id: 1,
                    accepted: 0,
                    rejected: 1,
                    lsn: 0,
                    applied_seq,
                    status,
                },
            )
            .unwrap();
            crate::sync::transport::dispatch_acks::handle_timeseries_ack(client, delegate, &frame)
                .await;
        }
        EngineKind::Kv => {
            crate::sync::transport::dispatch_kv::apply_kv_push_ack(
                client,
                delegate,
                &KvPushAckMsg {
                    collection: "rows".into(),
                    key: b"key".to_vec(),
                    batch_id: 1,
                    accepted: false,
                    reject_reason: Some("row refused".into()),
                    applied_seq,
                    status,
                },
            )
            .await;
        }
        _ => unreachable!("test engine"),
    }
}

#[tokio::test]
async fn consumed_rejection_retires_and_next_write_uses_the_next_sequence() {
    for kind in [EngineKind::Columnar, EngineKind::Timeseries, EngineKind::Kv] {
        let (db, client, delegate) =
            fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        enqueue(&db, kind).await;
        assert!(
            push_kind(kind, &client, &delegate, &sink)
                .await
                .is_continue()
        );
        reject(kind, &client, &delegate, 1).await;
        assert!(!client.is_fenced());
        assert_eq!(count(&db, kind).await, 0);
        let stream = stream_id_for(kind, "rows");
        assert_eq!(db.stream_seq.last_acked(stream).await, 1);
        enqueue(&db, kind).await;
        assert!(
            push_kind(kind, &client, &delegate, &sink)
                .await
                .is_continue()
        );
        assert_eq!(db.stream_seq.last_assigned(stream).await, 2);
        delegate.clear_engine_in_flight().await;
        let (id, seq) = match kind {
            EngineKind::Columnar => {
                let pending = delegate.pending_columnar_batches().await.unwrap();
                (
                    PendingPayload::batch_id(&pending[0].1),
                    PendingPayload::seq(&pending[0].1),
                )
            }
            EngineKind::Timeseries => {
                let pending = delegate.pending_timeseries_batches().await.unwrap();
                (pending[0].1.batch_id, pending[0].1.seq)
            }
            EngineKind::Kv => {
                let pending = delegate.pending_kv_writes().await.unwrap();
                (pending[0].1.batch_id, pending[0].1.seq)
            }
            _ => unreachable!("test engine"),
        };
        assert_eq!((id, seq), (2, 2));
        db.shutdown().await;
    }
}

#[tokio::test]
async fn unconsumed_rejection_retains_exact_pending_sequence_and_halts_push() {
    for kind in [EngineKind::Columnar, EngineKind::Timeseries, EngineKind::Kv] {
        let (db, client, delegate) =
            fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        enqueue(&db, kind).await;
        assert!(
            push_kind(kind, &client, &delegate, &sink)
                .await
                .is_continue()
        );
        reject(kind, &client, &delegate, 0).await;
        assert!(client.is_fenced());
        assert_eq!(count(&db, kind).await, 1);
        assert_eq!(
            db.stream_seq.last_acked(stream_id_for(kind, "rows")).await,
            0
        );
        let pending = match kind {
            EngineKind::Columnar => delegate.pending_columnar_batches().await.unwrap().len(),
            EngineKind::Timeseries => delegate.pending_timeseries_batches().await.unwrap().len(),
            EngineKind::Kv => delegate.pending_kv_writes().await.unwrap().len(),
            _ => unreachable!("test engine"),
        };
        assert_eq!(pending, 0);
        db.shutdown().await;
    }
}

#[tokio::test]
async fn unusable_timeseries_batch_retains_data_without_consuming_a_new_sequence() {
    for already_stamped in [false, true] {
        let (db, client, delegate) =
            fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
        let queue = db.timeseries_outbound.as_ref().unwrap();
        queue
            .enqueue_row(
                "metrics",
                vec!["time".into(), "value".into()],
                vec![Value::String("invalid timestamp".into()), Value::Float(2.0)],
            )
            .await
            .unwrap();
        enqueue_timeseries(&db, "metrics").await;
        if already_stamped {
            let (key, mut batch) = delegate
                .pending_timeseries_batches()
                .await
                .unwrap()
                .remove(0);
            assert!(
                delegate
                    .stamp_timeseries_batch(&key, &mut batch)
                    .await
                    .unwrap()
            );
        }
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        assert!(
            super::super::super::timeseries::push(&client, &delegate, &sink)
                .await
                .is_break()
        );
        assert!(client.is_fenced());
        assert!(sink.lock().await.frames.is_empty());
        let pending = delegate.pending_timeseries_batches().await.unwrap();
        assert_eq!(pending.len(), 2);
        assert_eq!(pending[0].1.seq, u64::from(already_stamped));
        assert_eq!(pending[1].1.seq, 0);
        assert_eq!(
            db.stream_seq
                .last_assigned(stream_id_for(EngineKind::Timeseries, "metrics"))
                .await,
            u64::from(already_stamped)
        );
        db.shutdown().await;
    }
}

type Fixture = (
    Arc<NodeDbLite<PagedbStorageMem>>,
    Arc<SyncClient>,
    Arc<dyn SyncDelegate>,
    Arc<Mutex<RecordingSink>>,
);

/// Rows 1 and 2 of `cols` sent and retired, then `DELETE ... id = 2` sent
/// and awaiting its ACK. Returns the fixture and the delete's batch ID.
async fn in_flight_delete() -> (Fixture, u64) {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    columnar_with_two_rows(&db).await;
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(count(&db, EngineKind::Columnar).await, 0);

    sink.lock().await.acknowledge = None;
    sql(&db, "DELETE FROM cols WHERE id = 2").await;
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let deletes = delete_frames(&sink.lock().await.frames);
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].seq, 3);
    let batch_id = deletes[0].batch_id;
    ((db, client, delegate, sink), batch_id)
}

/// Route a `ColumnarDeleteAck` for `cols` through frame dispatch.
async fn delete_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    batch_id: u64,
    applied_seq: u64,
    status: AckStatus,
) {
    let rejected = u64::from(matches!(status, AckStatus::Rejected { .. }));
    let reject_reason = match &status {
        AckStatus::Rejected { reason } => Some(reason.clone()),
        _ => None,
    };
    let frame = SyncFrame::try_encode(
        SyncMessageType::ColumnarDeleteAck,
        &ColumnarDeleteAckMsg {
            collection: "cols".into(),
            batch_id,
            accepted: 1 - rejected,
            rejected,
            reject_reason,
            applied_seq,
            status,
        },
    )
    .unwrap();
    assert_eq!(frame.msg_type as u8, 0xB1);
    crate::sync::transport::dispatch::dispatch_frame(client, delegate, &frame).await;
}

#[tokio::test]
async fn terminal_delete_acks_retire_the_entry_and_advance_the_frontier() {
    for status in [
        AckStatus::Applied,
        AckStatus::Duplicate,
        AckStatus::Rejected {
            reason: "key refused".into(),
        },
    ] {
        let ((db, client, delegate, sink), batch_id) = in_flight_delete().await;
        delete_ack(&client, &delegate, batch_id, 3, status.clone()).await;
        assert!(!client.is_fenced(), "{status:?} must not fence");
        assert_eq!(count(&db, EngineKind::Columnar).await, 0, "{status:?}");
        let stream = stream_id_for(EngineKind::Columnar, "cols");
        assert_eq!(db.stream_seq.last_acked(stream).await, 3, "{status:?}");

        sql(&db, "INSERT INTO cols (id, label) VALUES (3, 'three')").await;
        assert!(push(&client, &delegate, &sink).await.is_continue());
        assert_eq!(
            columnar_frames(&sink.lock().await.frames).last(),
            Some(&(0xA0, 4)),
            "{status:?}"
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn fenced_delete_ack_fences_and_retains_the_entry() {
    let ((db, client, delegate, sink), batch_id) = in_flight_delete().await;
    delete_ack(&client, &delegate, batch_id, 0, AckStatus::Fenced).await;
    assert!(client.is_fenced());
    assert_eq!(count(&db, EngineKind::Columnar).await, 1);
    // A reconnect clears in-flight. The fence still stops the re-send.
    delegate.clear_engine_in_flight().await;
    let sent = sink.lock().await.frames.len();
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert_eq!(sink.lock().await.frames.len(), sent);
    db.shutdown().await;
}

#[tokio::test]
async fn accepted_delete_ack_keeps_the_entry_in_flight() {
    let ((db, client, delegate, _sink), batch_id) = in_flight_delete().await;
    delete_ack(&client, &delegate, batch_id, 2, AckStatus::Accepted).await;
    assert!(!client.is_fenced());
    assert_eq!(count(&db, EngineKind::Columnar).await, 1);
    assert!(
        delegate
            .pending_columnar_batches()
            .await
            .unwrap()
            .is_empty()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn undecodable_ack_retires_nothing_and_fences_nothing() {
    let ((db, client, delegate, _sink), _batch_id) = in_flight_delete().await;
    let stream = stream_id_for(EngineKind::Columnar, "cols");
    let acked = db.stream_seq.last_acked(stream).await;
    // 0xc1 is the one MessagePack marker no encoder writes.
    for msg_type in [
        SyncMessageType::ColumnarDeleteAck,
        SyncMessageType::DeltaAck,
    ] {
        let frame = {
            let mut frame = SyncFrame::new_msgpack(msg_type, &()).expect("an empty body encodes");
            frame.body = vec![0xc1];
            frame
        };
        crate::sync::transport::dispatch::dispatch_frame(&client, &delegate, &frame).await;
    }
    assert!(!client.is_fenced());
    assert_eq!(count(&db, EngineKind::Columnar).await, 1);
    assert_eq!(db.stream_seq.last_acked(stream).await, acked);
    // The entry stays in flight: no drain picks it up before a reconnect.
    assert!(
        delegate
            .pending_columnar_batches()
            .await
            .unwrap()
            .is_empty()
    );
    // Only the stale-timeout pass counts an eviction.
    assert_eq!(
        client
            .metrics()
            .stale_timeouts
            .load(std::sync::atomic::Ordering::Relaxed),
        0
    );
    db.shutdown().await;
}

#[tokio::test]
async fn gap_delete_ack_clears_in_flight_and_resends_the_same_sequence() {
    let ((db, client, delegate, sink), batch_id) = in_flight_delete().await;
    delete_ack(
        &client,
        &delegate,
        batch_id,
        2,
        AckStatus::Gap { expected: 3 },
    )
    .await;
    assert!(!client.is_fenced());
    assert_eq!(count(&db, EngineKind::Columnar).await, 1);
    let pending = delegate.pending_columnar_batches().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert!(matches!(pending[0].1, PendingColumnarEntry::Delete(_)));
    assert_eq!(PendingPayload::seq(&pending[0].1), 3);

    assert!(push(&client, &delegate, &sink).await.is_continue());
    let deletes = delete_frames(&sink.lock().await.frames);
    assert_eq!(deletes.len(), 2);
    assert_eq!((deletes[1].batch_id, deletes[1].seq), (batch_id, 3));
    assert_eq!(delete_keys(&deletes[1]), vec![Value::Integer(2)]);
    db.shutdown().await;
}
