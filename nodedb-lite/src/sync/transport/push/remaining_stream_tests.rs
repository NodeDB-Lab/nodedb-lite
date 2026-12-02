use super::*;
use crate::storage::engine::StorageEngine;
use crate::sync::{
    SyncConfig,
    outbound::{
        kv::{PendingKvOp, PendingKvWrite},
        vector::test_storage::InterruptedStorage,
    },
};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
use nodedb_client::NodeDb;
use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
    value::Value,
};
use std::sync::atomic::Ordering;
use std::time::Duration;

#[path = "remaining_stream_support.rs"]
mod support;
use support::RecordingSink;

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

async fn enqueue_timeseries<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) {
    db.timeseries_outbound
        .as_ref()
        .unwrap()
        .enqueue_row(
            collection,
            vec!["time".into(), "value".into()],
            vec![Value::Integer(1_000), Value::Float(2.0)],
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn immediate_ack_retires_registered_columnar_timeseries_and_kv() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    db.columnar_outbound
        .as_ref()
        .unwrap()
        .enqueue_row("columns", vec![Value::Integer(7)], vec![])
        .await
        .unwrap();
    enqueue_timeseries(&db, "metrics").await;
    db.kv_outbound
        .as_ref()
        .unwrap()
        .enqueue(&PendingKvWrite::new("kv", b"key", PendingKvOp::Delete))
        .await
        .unwrap();
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert!(
        super::super::timeseries::push(&client, &delegate, &sink)
            .await
            .is_continue()
    );
    assert!(
        super::super::kv::push(&client, &delegate, &sink)
            .await
            .is_continue()
    );
    assert_eq!(
        db.columnar_outbound.as_ref().unwrap().len().await.unwrap(),
        0
    );
    assert_eq!(
        db.timeseries_outbound
            .as_ref()
            .unwrap()
            .len()
            .await
            .unwrap(),
        0
    );
    assert_eq!(
        db.kv_outbound
            .as_ref()
            .unwrap()
            .pending_count()
            .await
            .unwrap(),
        0
    );
    db.shutdown().await;
}

#[tokio::test]
async fn timeseries_applied_prefix_is_scoped_to_collection_and_batch_identity() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    enqueue_timeseries(&db, "first").await;
    enqueue_timeseries(&db, "second").await;
    enqueue_timeseries(&db, "first").await;
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(
        super::super::timeseries::push(&client, &delegate, &sink)
            .await
            .is_continue()
    );
    assert!(
        delegate
            .acknowledge_timeseries_batch(3, "second", 2)
            .await
            .is_err()
    );
    delegate
        .acknowledge_timeseries_batch(3, "first", 2)
        .await
        .unwrap();
    assert_eq!(
        db.timeseries_outbound
            .as_ref()
            .unwrap()
            .len()
            .await
            .unwrap(),
        1
    );
    delegate.clear_engine_in_flight().await;
    let pending = delegate.pending_timeseries_batches().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.collection, "second");
    assert_eq!(pending[0].1.seq, 1);
    db.shutdown().await;
}

#[path = "remaining_rejection_tests.rs"]
mod rejection_tests;

#[tokio::test]
async fn send_error_clears_correlation_and_reuses_durable_sequence() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    enqueue_timeseries(&db, "metrics").await;
    let mut recording = RecordingSink::new();
    recording.reject_send = true;
    let sink = Arc::new(Mutex::new(recording));
    assert!(
        super::super::timeseries::push(&client, &delegate, &sink)
            .await
            .is_break()
    );
    let pending = delegate.pending_timeseries_batches().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].1.seq, 1);
    sink.lock().await.reject_send = false;
    assert!(
        super::super::timeseries::push(&client, &delegate, &sink)
            .await
            .is_continue()
    );
    delegate.clear_engine_in_flight().await;
    assert_eq!(
        delegate.pending_timeseries_batches().await.unwrap()[0]
            .1
            .seq,
        1
    );
    db.shutdown().await;
}

#[tokio::test]
async fn sequence_storage_error_stops_at_the_first_pending_entry() {
    let (db, client, delegate) = fixture(InterruptedStorage::new().await).await;
    let queue = db.columnar_outbound.as_ref().unwrap();
    for value in [7, 8] {
        queue
            .enqueue_row("columns", vec![Value::Integer(value)], vec![])
            .await
            .unwrap();
    }
    db.storage.mode.store(1, Ordering::SeqCst);
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(sink.lock().await.frames.is_empty());
    assert!(
        delegate
            .pending_columnar_batches()
            .await
            .unwrap()
            .iter()
            .all(|(_, batch)| PendingPayload::seq(batch) == 0)
    );
    assert!(push(&client, &delegate, &sink).await.is_continue());
    delegate.clear_engine_in_flight().await;
    let pending = delegate.pending_columnar_batches().await.unwrap();
    assert_eq!(
        pending
            .iter()
            .map(|(_, batch)| PendingPayload::seq(batch))
            .collect::<Vec<_>>(),
        [1, 2]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn cancelled_stamp_completes_before_retry_and_shutdown_drains_it() {
    let (db, _client, delegate) = fixture(InterruptedStorage::new().await).await;
    db.kv_outbound
        .as_ref()
        .unwrap()
        .enqueue(&PendingKvWrite::new("kv", b"key", PendingKvOp::Delete))
        .await
        .unwrap();
    let (key, mut write) = delegate.pending_kv_writes().await.unwrap().pop().unwrap();
    db.storage.mode.store(3, Ordering::SeqCst);
    let stamping = {
        let delegate = delegate.clone();
        tokio::spawn(async move { delegate.stamp_kv_write(&key, &mut write).await })
    };
    tokio::time::timeout(Duration::from_secs(5), db.storage.entered.notified())
        .await
        .unwrap();
    stamping.abort();
    assert!(stamping.await.unwrap_err().is_cancelled());
    let closing = db.clone();
    let shutdown = tokio::spawn(async move { closing.shutdown().await });
    tokio::task::yield_now().await;
    assert!(!shutdown.is_finished());
    db.storage.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .unwrap()
        .unwrap();
    assert!(
        db.kv_outbound
            .as_ref()
            .unwrap()
            .enqueue(&PendingKvWrite::new("kv", b"late", PendingKvOp::Delete))
            .await
            .is_err()
    );
    let bytes = db
        .storage
        .get(Namespace::KvPushPending, &1u64.to_be_bytes())
        .await
        .unwrap()
        .unwrap();
    let durable = zerompk::from_msgpack::<PendingKvWrite>(&bytes).unwrap();
    assert_eq!(durable.seq, 1);
}

#[tokio::test]
async fn unresolved_ack_retains_correlation_and_requires_reopen_to_recover() {
    let (db, client, delegate) = fixture(InterruptedStorage::new().await).await;
    let queue = db.columnar_outbound.as_ref().unwrap();
    queue
        .enqueue_row("columns", vec![Value::Integer(7)], vec![])
        .await
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let key = 1u64.to_be_bytes();
    let payload = db
        .storage
        .get(Namespace::ColumnarPending, &key)
        .await
        .unwrap()
        .unwrap();
    let PendingColumnarEntry::Insert(original) =
        <PendingColumnarEntry as PendingPayload>::decode(&payload).unwrap()
    else {
        panic!("the durable entry is an insert");
    };
    assert_eq!(
        (
            original.batch_id,
            original.collection.as_str(),
            original.seq
        ),
        (1, "columns", 1)
    );
    assert_eq!(original.rows, vec![vec![Value::Integer(7)]]);

    db.storage.mode.store(5, Ordering::SeqCst);
    assert!(
        delegate
            .acknowledge_columnar_batch(1, "columns", 1)
            .await
            .is_err()
    );
    let mismatch = delegate
        .acknowledge_columnar_batch(1, "wrong", 1)
        .await
        .unwrap_err();
    assert!(
        matches!(mismatch, crate::error::LiteError::Sync { ref detail } if detail.contains("collection contradicts its batch ID"))
    );

    db.storage.unreadable.store(false, Ordering::SeqCst);
    let unresolved = delegate
        .acknowledge_columnar_batch(1, "columns", 1)
        .await
        .unwrap_err();
    assert!(
        matches!(unresolved, crate::error::LiteError::Storage { ref detail } if detail.contains("requires recovery"))
    );
    assert!(
        queue
            .enqueue_row("columns", vec![Value::Integer(8)], vec![])
            .await
            .is_err()
    );
    assert!(queue.drain_batch(1).await.is_err());
    // The backend committed the atomic retirement before its receipt became unreadable.
    assert!(
        db.storage
            .get(Namespace::ColumnarPending, &key)
            .await
            .unwrap()
            .is_none()
    );
    db.shutdown().await;

    let reopened = crate::sync::ColumnarOutbound::open(Arc::clone(&db.storage))
        .await
        .unwrap();
    let tracker = crate::sync::StreamSeqTracker::load(Arc::clone(&db.storage))
        .await
        .unwrap();
    let stream = stream_id_for(EngineKind::Columnar, "columns");
    assert_eq!(reopened.len().await.unwrap(), 0);
    assert_eq!(tracker.last_acked(stream).await, 1);
    reopened
        .enqueue_row("columns", vec![Value::Integer(8)], vec![])
        .await
        .unwrap();
    let (key, batch) = reopened.drain_batch(1).await.unwrap().remove(0);
    assert_eq!(PendingPayload::batch_id(&batch), 2);
    assert_eq!(
        reopened.stamp(&tracker, &key, &batch).await.unwrap(),
        crate::sync::stream_seq::PendingStamp::Ready(2)
    );
}

#[tokio::test]
async fn startup_rejects_malformed_pending_records_when_sync_is_disabled() {
    for namespace in [
        Namespace::ColumnarPending,
        Namespace::TimeseriesPending,
        Namespace::KvPushPending,
    ] {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        storage
            .put(namespace, b"invalid key", b"invalid payload")
            .await
            .unwrap();
        assert!(
            NodeDbLite::open_with_config(
                storage,
                LiteConfig {
                    auto_flush_ms: 0,
                    sync_enabled: false,
                    ..LiteConfig::default()
                }
            )
            .await
            .is_err()
        );
    }
}

#[tokio::test]
async fn stream_sequence_assignment_returns_storage_errors() {
    let (db, _, delegate) = fixture(InterruptedStorage::new().await).await;
    db.storage.mode.store(1, Ordering::SeqCst);
    assert!(
        delegate
            .next_stream_seq(stream_id_for(EngineKind::Array, "array"))
            .await
            .is_err()
    );
    assert_eq!(
        delegate
            .next_stream_seq(stream_id_for(EngineKind::Array, "array"))
            .await
            .unwrap(),
        1
    );
    db.shutdown().await;
}

/// Run one SQL statement on Lite and panic with the statement on error.
async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
}

/// A Lite columnar collection `cols` keyed by `id`, with rows 1 and 2.
async fn columnar_with_two_rows<S: StorageEngine>(db: &NodeDbLite<S>) {
    sql(
        db,
        "CREATE COLLECTION cols (id BIGINT NOT NULL PRIMARY KEY, label VARCHAR) \
         WITH storage = 'columnar'",
    )
    .await;
    sql(db, "INSERT INTO cols (id, label) VALUES (1, 'one')").await;
    sql(db, "INSERT INTO cols (id, label) VALUES (2, 'two')").await;
}

/// Every recorded columnar data frame as (type code, seq), in send order.
fn columnar_frames(frames: &[SyncFrame]) -> Vec<(u8, u64)> {
    frames
        .iter()
        .filter_map(|frame| match frame.msg_type {
            SyncMessageType::ColumnarInsert => {
                let msg: ColumnarInsertMsg = frame.decode_body().unwrap();
                Some((frame.msg_type as u8, msg.seq))
            }
            SyncMessageType::ColumnarDelete => {
                let msg: ColumnarDeleteMsg = frame.decode_body().unwrap();
                Some((frame.msg_type as u8, msg.seq))
            }
            _ => None,
        })
        .collect()
}

/// Every recorded `ColumnarDelete` frame body, in send order.
fn delete_frames(frames: &[SyncFrame]) -> Vec<ColumnarDeleteMsg> {
    frames
        .iter()
        .filter(|frame| frame.msg_type == SyncMessageType::ColumnarDelete)
        .map(|frame| frame.decode_body().unwrap())
        .collect()
}

/// The decoded keys of a `Keys` delete.
fn delete_keys(msg: &ColumnarDeleteMsg) -> Vec<Value> {
    let ColumnarDeleteOp::Keys { pks } = &msg.op else {
        panic!("expected a key delete, got {:?}", msg.op);
    };
    pks.iter()
        .map(|pk| zerompk::from_msgpack::<Value>(pk).unwrap())
        .collect()
}

#[tokio::test]
async fn delete_frame_carries_key_identity_and_shares_the_insert_sequence() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    client.load_producer_state(41, 5).await;
    columnar_with_two_rows(&db).await;
    sql(&db, "DELETE FROM cols WHERE id = 2").await;
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());

    let recording = sink.lock().await;
    assert_eq!(
        columnar_frames(&recording.frames),
        [(0xA0, 1), (0xA0, 2), (0xB0, 3)]
    );
    let deletes = delete_frames(&recording.frames);
    assert_eq!(deletes.len(), 1);
    let delete = &deletes[0];
    assert_eq!(delete.collection, "cols");
    assert_eq!(delete.lite_id, delegate.sync_identity().lite_id);
    assert_eq!((delete.producer_id, delete.epoch, delete.seq), (41, 5, 3));
    assert_eq!(delete_keys(delete), vec![Value::Integer(2)]);
    drop(recording);

    delegate.clear_engine_in_flight().await;
    let pending = delegate.pending_columnar_batches().await.unwrap();
    let (_, last) = pending.last().unwrap();
    assert!(matches!(last, PendingColumnarEntry::Delete(_)));
    assert_eq!(PendingPayload::batch_id(last), delete.batch_id);
    assert_eq!(PendingPayload::seq(last), 3);
    db.shutdown().await;
}

#[tokio::test]
async fn composite_key_delete_sends_every_key_column_as_one_array() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    sql(
        &db,
        "CREATE COLLECTION cck (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='columnar')",
    )
    .await;
    sql(
        &db,
        "INSERT INTO cck (region, id, x) VALUES ('eu', 1, 10), ('eu', 2, 20)",
    )
    .await;
    sql(&db, "DELETE FROM cck WHERE region = 'eu' AND id = 1").await;
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());

    let deletes = delete_frames(&sink.lock().await.frames);
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].collection, "cck");
    assert_eq!(
        delete_keys(&deletes[0]),
        vec![Value::Array(vec![
            Value::String("eu".into()),
            Value::Integer(1)
        ])]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn truncate_sends_a_truncate_frame_after_the_inserts() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    columnar_with_two_rows(&db).await;
    sql(&db, "TRUNCATE cols").await;
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());

    let recording = sink.lock().await;
    assert_eq!(
        columnar_frames(&recording.frames),
        [(0xA0, 1), (0xA0, 2), (0xB0, 3)]
    );
    let deletes = delete_frames(&recording.frames);
    assert_eq!(
        deletes[0].op,
        ColumnarDeleteOp::Truncate {
            erase_history: false
        }
    );
    assert_eq!(deletes[0].collection, "cols");
    drop(recording);
    db.shutdown().await;
}

/// A truncate that erases a bitemporal collection's history sends an
/// erasing truncate frame.
#[tokio::test]
async fn erasing_truncate_sends_erase_history() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    sql(
        &db,
        "CREATE COLLECTION hist (id BIGINT NOT NULL PRIMARY KEY, label VARCHAR) \
         WITH (engine='columnar', bitemporal=true)",
    )
    .await;
    sql(&db, "INSERT INTO hist (id, label) VALUES (1, 'one')").await;
    db.columnar_engine()
        .truncate("hist", crate::engine::columnar::TruncateEnd::Erase)
        .await
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());

    let recording = sink.lock().await;
    assert_eq!(columnar_frames(&recording.frames), [(0xA0, 1), (0xB0, 2)]);
    let deletes = delete_frames(&recording.frames);
    assert_eq!(
        deletes[0].op,
        ColumnarDeleteOp::Truncate {
            erase_history: true
        }
    );
    assert_eq!(deletes[0].collection, "hist");
    drop(recording);
    db.shutdown().await;
}

#[tokio::test]
async fn immediate_ack_retires_a_delete_and_the_inserts_before_it() {
    let (db, client, delegate) = fixture(PagedbStorageMem::open_in_memory().await.unwrap()).await;
    columnar_with_two_rows(&db).await;
    sql(&db, "DELETE FROM cols WHERE id = 1").await;
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        db.columnar_outbound.as_ref().unwrap().len().await.unwrap(),
        0
    );
    assert_eq!(
        db.stream_seq
            .last_acked(stream_id_for(EngineKind::Columnar, "cols"))
            .await,
        3
    );
    db.shutdown().await;
}
