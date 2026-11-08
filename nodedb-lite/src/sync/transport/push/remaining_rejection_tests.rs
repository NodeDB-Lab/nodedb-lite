use super::*;
use nodedb_types::sync::wire::{AckStatus, ColumnarInsertAckMsg, KvPushAckMsg, TimeseriesAckMsg};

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
                (pending[0].1.batch_id, pending[0].1.seq)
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
