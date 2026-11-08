//! KV row bytes remain opaque during durable identity checks.

use super::{PendingPayload, identity_values::snapshot};
use crate::{
    storage::{engine::StorageEngine, pagedb_storage::PagedbStorageMem},
    sync::{
        outbound::{KvOutbound, PendingKvOp, PendingKvWrite},
        stream_seq::{PendingStamp, StreamSeqTracker},
    },
};
use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};
use std::sync::Arc;

const ROW: &[u8] = &[0x82, 0xa1, b'z', 1, 0xa1, b'a', 2];
const REORDERED_ROW: &[u8] = &[0x82, 0xa1, b'a', 2, 0xa1, b'z', 1];
fn pending() -> PendingKvWrite {
    PendingKvWrite::new(
        "records",
        b"key",
        PendingKvOp::Put {
            row: ROW.to_vec(),
            expire_at_ms: 17,
        },
    )
}
fn row(write: &PendingKvWrite) -> &[u8] {
    match &write.op {
        PendingKvOp::Put { row, .. } => row,
        PendingKvOp::Delete => panic!("expected Put"),
    }
}
fn reorder(write: &mut PendingKvWrite) {
    let PendingKvOp::Put { row, .. } = &mut write.op else {
        panic!("expected Put");
    };
    *row = REORDERED_ROW.to_vec();
}
#[tokio::test]
async fn noncanonical_kv_row_bytes_survive_reopen_stamp_correlation_and_ack() {
    assert_ne!(ROW, REORDERED_ROW);
    assert_eq!(
        nodedb_types::value_from_msgpack(ROW).unwrap(),
        nodedb_types::value_from_msgpack(REORDERED_ROW).unwrap()
    );
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = KvOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.enqueue(&pending()).await.unwrap();
    drop(queue);
    let queue = KvOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let (key, batch) = queue.drain(1).await.unwrap().remove(0);
    assert_eq!(row(&batch), ROW);
    let PendingStamp::Ready(seq) = queue.stamp(&tracker, &key, &batch).await.unwrap() else {
        panic!("entry retired");
    };
    assert_eq!(row(&queue.drain(1).await.unwrap()[0].1), ROW);
    drop(queue);
    drop(tracker);
    let queue = KvOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(storage).await.unwrap();
    let (reopened_key, batch) = queue.drain(1).await.unwrap().remove(0);
    assert_eq!(reopened_key, key);
    assert_eq!(row(&batch), ROW);
    assert_eq!(batch.seq, seq);
    assert_eq!(
        queue.stamp(&tracker, &key, &batch).await.unwrap(),
        PendingStamp::Ready(seq)
    );
    queue.mark_in_flight(&batch).await.unwrap();
    queue
        .retire_applied(&tracker, batch.batch_id, "records", seq)
        .await
        .unwrap();
    assert_eq!(queue.pending_count().await.unwrap(), 0);
    assert_eq!(
        tracker
            .last_acked(stream_id_for(EngineKind::Kv, "records"))
            .await,
        seq
    );
}
#[tokio::test]
async fn kv_stamp_rejects_semantically_equal_rows_with_changed_raw_bytes() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = KvOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.enqueue(&pending()).await.unwrap();
    let (key, mut batch) = queue.drain(1).await.unwrap().remove(0);
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let before = snapshot(&storage, Namespace::KvPushPending, &key).await;
    reorder(&mut batch);
    assert!(queue.stamp(&tracker, &key, &batch).await.is_err());
    assert_eq!(
        snapshot(&storage, Namespace::KvPushPending, &key).await,
        before
    );
    assert_eq!(storage.count(Namespace::KvPushPending).await.unwrap(), 1);
    assert_eq!(
        tracker
            .last_assigned(stream_id_for(EngineKind::Kv, "records"))
            .await,
        0
    );
}
#[tokio::test]
async fn kv_ack_rejects_changed_raw_bytes_without_retiring_entry_or_frontier() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = KvOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.enqueue(&pending()).await.unwrap();
    let (key, mut batch) = queue.drain(1).await.unwrap().remove(0);
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let PendingStamp::Ready(seq) = queue.stamp(&tracker, &key, &batch).await.unwrap() else {
        panic!("entry retired");
    };
    batch.seq = seq;
    queue.mark_in_flight(&batch).await.unwrap();
    let mut changed = batch.clone();
    reorder(&mut changed);
    storage
        .put(Namespace::KvPushPending, &key, &changed.encode().unwrap())
        .await
        .unwrap();
    let before = snapshot(&storage, Namespace::KvPushPending, &key).await;
    assert!(
        queue
            .retire_applied(&tracker, batch.batch_id, "records", seq)
            .await
            .is_err()
    );
    assert_eq!(
        snapshot(&storage, Namespace::KvPushPending, &key).await,
        before
    );
    assert_eq!(storage.count(Namespace::KvPushPending).await.unwrap(), 1);
    let stream = stream_id_for(EngineKind::Kv, "records");
    assert_eq!(tracker.last_assigned(stream).await, seq);
    assert_eq!(tracker.last_acked(stream).await, 0);
}
