//! Durable queue identity, admission, ACK isolation, and cancellation coverage.

use super::{
    DurableOutboundQueue, PendingPayload,
    test_storage::{InterruptedStorage, Interruption},
};
use crate::{
    error::LiteError,
    storage::{engine::StorageEngine, pagedb_storage::PagedbStorageMem},
    sync::{
        outbound::{ColumnarOutbound, PendingColumnarBatch, TimeseriesOutbound},
        stream_seq::{PendingStamp, StreamSeqTracker},
    },
};
use nodedb_types::{Namespace, value::Value};
use std::{sync::Arc, time::Duration};

async fn stamp<S: StorageEngine>(
    q: &ColumnarOutbound<S>,
    tracker: &StreamSeqTracker<S>,
    key: &[u8],
    batch: &mut PendingColumnarBatch,
) {
    match q.stamp(tracker, key, batch).await.unwrap() {
        PendingStamp::Ready(seq) => batch.seq = seq,
        PendingStamp::Retired => panic!("entry retired before send"),
    }
}
#[tokio::test]
async fn empty_reopen_preserves_last_allocated_identity() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![Value::Integer(1)], vec![])
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let (key, mut batch) = q.drain_batch(1).await.unwrap().remove(0);
    stamp(&q, &tracker, &key, &mut batch).await;
    q.mark_in_flight(&batch).await.unwrap();
    q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
        .await
        .unwrap();
    assert_eq!(q.len().await.unwrap(), 0);
    drop(q);
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(storage).await.unwrap();
    let stream = nodedb_types::sync::wire::stream_id_for(
        nodedb_types::sync::wire::EngineKind::Columnar,
        "a",
    );
    assert_eq!(tracker.last_acked(stream).await, batch.seq);
    q.enqueue_row("a", vec![Value::Integer(2)], vec![])
        .await
        .unwrap();
    let (next_key, mut next) = q.drain_batch(1).await.unwrap().remove(0);
    assert!(next.batch_id > batch.batch_id);
    stamp(&q, &tracker, &next_key, &mut next).await;
    assert_eq!(next.seq, batch.seq + 1);
}
#[tokio::test]
async fn recovery_rejects_missing_high_water_mismatched_ids_and_malformed_keys() {
    for case in 0..3 {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let batch = PendingColumnarBatch {
            batch_id: if case == 1 { 2 } else { 1 },
            collection: "a".into(),
            rows: vec![],
            schema_bytes: vec![],
            seq: 0,
        };
        let key = if case == 2 {
            vec![1]
        } else {
            1u64.to_be_bytes().to_vec()
        };
        storage
            .put(Namespace::ColumnarPending, &key, &batch.encode().unwrap())
            .await
            .unwrap();
        if case != 0 {
            storage
                .put(
                    Namespace::Meta,
                    b"outbound_columnar_high_water",
                    &2u64.to_be_bytes(),
                )
                .await
                .unwrap();
        }
        assert!(matches!(
            ColumnarOutbound::open(storage).await,
            Err(LiteError::Corrupted { .. })
        ));
    }
}
#[tokio::test]
async fn concurrent_admission_reserves_capacity_once() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = ColumnarOutbound::open_with_cap(storage, 1).await.unwrap();
    let (first, second) = tokio::join!(
        q.enqueue_row("a", vec![], vec![]),
        q.enqueue_row("b", vec![], vec![])
    );
    assert_eq!(usize::from(first.is_ok()) + usize::from(second.is_ok()), 1);
    assert_eq!(q.len().await.unwrap(), 1);
}
#[tokio::test]
async fn timeseries_ack_frontiers_are_scoped_to_collection() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = TimeseriesOutbound::open(Arc::clone(&storage))
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(storage).await.unwrap();
    q.enqueue_row("a", vec!["v".into()], vec![Value::Integer(1)])
        .await
        .unwrap();
    q.enqueue_row("b", vec!["v".into()], vec![Value::Integer(2)])
        .await
        .unwrap();
    for (key, mut batch) in q.drain_batch(2).await.unwrap() {
        let PendingStamp::Ready(seq) = q.stamp(&tracker, &key, &batch).await.unwrap() else {
            panic!("retired");
        };
        batch.seq = seq;
        assert_eq!(seq, 1);
        q.mark_in_flight(&batch).await.unwrap();
    }
    q.retire_applied_ack(&tracker, u64::MAX, "a", 1)
        .await
        .unwrap();
    assert_eq!(q.len().await.unwrap(), 2);
    q.retire_applied_ack(&tracker, 1, "a", 1).await.unwrap();
    assert_eq!(q.len().await.unwrap(), 1);
    q.clear_in_flight().await;
    let remaining = q.drain_batch(2).await.unwrap();
    assert_eq!(remaining[0].1.collection, "b");
}
#[tokio::test]
async fn precommit_stamp_error_keeps_identity_and_allows_retry() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![], vec![]).await.unwrap();
    let (key, mut batch) = q.drain_batch(1).await.unwrap().remove(0);
    storage.interrupt(Interruption::Absent);
    assert!(q.stamp(&tracker, &key, &batch).await.is_err());
    assert_eq!(q.drain_batch(1).await.unwrap()[0].1.seq, 0);
    stamp(&q, &tracker, &key, &mut batch).await;
    assert_eq!(batch.seq, 1);
}
#[tokio::test]
async fn committed_error_publishes_stamp_and_ack_once() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![], vec![]).await.unwrap();
    let (key, mut batch) = q.drain_batch(1).await.unwrap().remove(0);
    storage.interrupt(Interruption::Committed);
    stamp(&q, &tracker, &key, &mut batch).await;
    q.mark_in_flight(&batch).await.unwrap();
    storage.interrupt(Interruption::Committed);
    q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
        .await
        .unwrap();
    q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
        .await
        .unwrap();
    assert_eq!(q.len().await.unwrap(), 0);
}
#[tokio::test]
async fn cancelled_stamp_and_ack_callers_leave_owned_operations_running() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let q = Arc::new(ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap());
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![], vec![]).await.unwrap();
    let (key, batch) = q.drain_batch(1).await.unwrap().remove(0);
    storage.interrupt(Interruption::Pause);
    let task = {
        let q = Arc::clone(&q);
        let tracker = tracker.clone();
        let key = key.clone();
        let batch = batch.clone();
        tokio::spawn(async move { q.stamp(&tracker, &key, &batch).await })
    };
    storage.entered.notified().await;
    task.abort();
    storage.resume.notify_one();
    let (_, batch) = tokio::time::timeout(Duration::from_secs(2), q.drain_batch(1))
        .await
        .unwrap()
        .unwrap()
        .remove(0);
    assert_eq!(batch.seq, 1);
    q.mark_in_flight(&batch).await.unwrap();
    storage.interrupt(Interruption::Pause);
    let task = {
        let q = Arc::clone(&q);
        let tracker = tracker.clone();
        tokio::spawn(async move {
            q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
                .await
        })
    };
    storage.entered.notified().await;
    task.abort();
    storage.resume.notify_one();
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(2), q.len())
            .await
            .unwrap()
            .unwrap(),
        0
    );
}
#[tokio::test]
async fn unknown_allocation_fences_until_nonblocking_close_drains_it() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    storage.interrupt(Interruption::Unknown);
    assert!(q.enqueue_row("a", vec![], vec![]).await.is_err());
    assert!(q.enqueue_row("a", vec![], vec![]).await.is_err());
    q.seal();
    tokio::time::timeout(Duration::from_secs(2), q.seal_and_drain())
        .await
        .unwrap();
}
#[tokio::test]
async fn sealed_clone_prevents_admission_on_every_handle() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = DurableOutboundQueue::open(storage, Namespace::ColumnarPending)
        .await
        .unwrap();
    q.clone().seal();
    assert!(q.prepare(0, |_| Ok(vec![])).await.is_err());
    q.seal_and_drain().await;
}

#[tokio::test]
async fn definite_absence_ack_retains_correlation_and_allows_retry() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![], vec![]).await.unwrap();
    let (key, mut batch) = q.drain_batch(1).await.unwrap().remove(0);
    stamp(&q, &tracker, &key, &mut batch).await;
    q.mark_in_flight(&batch).await.unwrap();
    storage.interrupt(Interruption::Absent);
    assert!(
        q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
            .await
            .is_err()
    );
    assert_eq!(q.len().await.unwrap(), 1);
    assert!(q.drain_batch(1).await.unwrap().is_empty());
    q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
        .await
        .unwrap();
    assert_eq!(q.len().await.unwrap(), 0);
}
#[tokio::test]
async fn unknown_ack_fences_queue_and_retains_correlation_until_close() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![], vec![]).await.unwrap();
    let (key, mut batch) = q.drain_batch(1).await.unwrap().remove(0);
    stamp(&q, &tracker, &key, &mut batch).await;
    q.mark_in_flight(&batch).await.unwrap();
    storage.interrupt(Interruption::Unknown);
    assert!(
        q.retire_applied(&tracker, batch.batch_id, "a", batch.seq)
            .await
            .is_err()
    );
    assert!(q.len().await.is_err());
    // A wrong collection still resolves through retained exact batch correlation.
    assert!(
        q.retire_applied(&tracker, batch.batch_id, "b", batch.seq)
            .await
            .is_err()
    );
    q.seal();
    tokio::time::timeout(Duration::from_secs(2), q.seal_and_drain())
        .await
        .unwrap();
}
#[tokio::test]
async fn changed_payload_identity_fences_queue_without_allocating_sequence() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    q.enqueue_row("a", vec![], vec![]).await.unwrap();
    let (key, batch) = q.drain_batch(1).await.unwrap().remove(0);
    let mut changed = batch.clone();
    changed.collection = "b".into();
    storage
        .put(Namespace::ColumnarPending, &key, &changed.encode().unwrap())
        .await
        .unwrap();
    assert!(q.stamp(&tracker, &key, &batch).await.is_err());
    assert!(q.len().await.is_err());
}

#[tokio::test]
async fn queue_fence_releases_waiting_admissions_before_retained_lease_drops() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = DurableOutboundQueue::open(storage, Namespace::ColumnarPending)
        .await
        .unwrap();
    let prepared = q.prepare(0, |_| Ok(vec![])).await.unwrap();
    let mut waiting = Box::pin(q.ensure_room(1));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut waiting)
            .await
            .is_err()
    );
    q.fence("injected unresolved queue outcome");
    assert!(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .is_err()
    );
    prepared.abort();
}

#[tokio::test]
async fn oversized_entry_roundtrips_reopens_and_drains_alone() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let schema = vec![7; 8 * 1024 * 1024 + 1];
    q.enqueue_row("a", vec![Value::Integer(1)], schema.clone())
        .await
        .unwrap();
    q.enqueue_row("b", vec![], vec![]).await.unwrap();
    let before = q.drain_batch(2).await.unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].1.schema_bytes, schema);
    let id = before[0].1.batch_id;
    drop(before);
    drop(q);
    let q = ColumnarOutbound::open(storage).await.unwrap();
    assert_eq!(q.len().await.unwrap(), 2);
    let after = q.drain_batch(2).await.unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].1.batch_id, id);
    assert_eq!(after[0].1.schema_bytes, schema);
}
