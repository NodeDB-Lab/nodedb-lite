//! Nested Object payloads retain exact durable identity through reopen and ACK.

use super::{PendingPayload, identity_values::row};
use crate::{
    storage::{engine::StorageEngine, pagedb_storage::PagedbStorageMem},
    sync::{
        outbound::{ColumnarOutbound, TimeseriesOutbound},
        stream_seq::{PendingStamp, StreamSeqTracker},
    },
};
use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};
use std::sync::Arc;

#[tokio::test]
async fn columnar_nested_objects_reopen_stamp_correlate_and_retire() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    for reverse in [false, true, false, true] {
        queue
            .enqueue_row("records", row(reverse), vec![3, 1, 2])
            .await
            .unwrap();
    }
    drop(queue);
    let queue = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    for (key, batch) in queue.drain_batch(4).await.unwrap() {
        assert_eq!(
            storage.get(Namespace::ColumnarPending, &key).await.unwrap(),
            Some(batch.encode().unwrap())
        );
        assert!(matches!(
            queue.stamp(&tracker, &key, &batch).await.unwrap(),
            PendingStamp::Ready(_)
        ));
    }
    drop(queue);
    drop(tracker);
    let queue = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let batches = queue.drain_batch(4).await.unwrap();
    assert_eq!(batches.len(), 4);
    for (key, batch) in &batches {
        assert_eq!(
            queue.stamp(&tracker, key, batch).await.unwrap(),
            PendingStamp::Ready(batch.seq())
        );
        queue.mark_in_flight(batch).await.unwrap();
    }
    for (_, batch) in batches {
        queue
            .retire_applied(&tracker, batch.batch_id(), batch.collection(), batch.seq())
            .await
            .unwrap();
    }
    assert_eq!(queue.len().await.unwrap(), 0);
    assert_eq!(
        tracker
            .last_acked(stream_id_for(EngineKind::Columnar, "records"))
            .await,
        4
    );
}
#[tokio::test]
async fn timeseries_nested_objects_reopen_stamp_correlate_and_retire() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = TimeseriesOutbound::open(Arc::clone(&storage))
        .await
        .unwrap();
    for reverse in [false, true, false, true] {
        queue
            .enqueue_row(
                "records",
                vec!["object".into(), "label".into()],
                row(reverse),
            )
            .await
            .unwrap();
    }
    drop(queue);
    let queue = TimeseriesOutbound::open(Arc::clone(&storage))
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    for (key, batch) in queue.drain_batch(4).await.unwrap() {
        assert_eq!(
            storage
                .get(Namespace::TimeseriesPending, &key)
                .await
                .unwrap(),
            Some(batch.encode().unwrap())
        );
        assert!(matches!(
            queue.stamp(&tracker, &key, &batch).await.unwrap(),
            PendingStamp::Ready(_)
        ));
    }
    drop(queue);
    drop(tracker);
    let queue = TimeseriesOutbound::open(Arc::clone(&storage))
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let batches = queue.drain_batch(4).await.unwrap();
    assert_eq!(batches.len(), 4);
    for (key, batch) in &batches {
        assert_eq!(
            queue.stamp(&tracker, key, batch).await.unwrap(),
            PendingStamp::Ready(batch.seq)
        );
        queue.mark_in_flight(batch).await.unwrap();
    }
    let (_, last) = batches.last().unwrap();
    queue
        .retire_applied_ack(&tracker, last.batch_id, &last.collection, last.seq)
        .await
        .unwrap();
    assert_eq!(queue.len().await.unwrap(), 0);
    assert_eq!(
        tracker
            .last_acked(stream_id_for(EngineKind::Timeseries, "records"))
            .await,
        4
    );
}
