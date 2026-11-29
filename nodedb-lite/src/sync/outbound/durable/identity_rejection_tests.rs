//! Canonical object encoding preserves exact immutable identity rejection.

use super::{
    PendingPayload,
    identity_values::{CHANGES, change_columnar, change_timeseries, row, snapshot},
};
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
async fn columnar_stamp_rejects_content_bits_collection_schema_and_column_order_changes() {
    for change in CHANGES {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let queue = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
        queue
            .enqueue_row("records", row(false), vec![3, 1, 2])
            .await
            .unwrap();
        let (key, mut batch) = queue.drain_batch(1).await.unwrap().remove(0);
        let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        let before = snapshot(&storage, Namespace::ColumnarPending, &key).await;
        change_columnar(&mut batch, change);
        assert!(
            queue.stamp(&tracker, &key, &batch).await.is_err(),
            "{change:?}"
        );
        assert_eq!(
            snapshot(&storage, Namespace::ColumnarPending, &key).await,
            before,
            "{change:?}"
        );
        assert_eq!(storage.count(Namespace::ColumnarPending).await.unwrap(), 1);
        assert_eq!(
            tracker
                .last_assigned(stream_id_for(EngineKind::Columnar, "records"))
                .await,
            0
        );
        assert_eq!(
            tracker
                .last_assigned(stream_id_for(EngineKind::Columnar, "other"))
                .await,
            0
        );
    }
}
#[tokio::test]
async fn timeseries_stamp_rejects_content_bits_collection_and_column_order_changes() {
    for change in CHANGES {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let queue = TimeseriesOutbound::open(Arc::clone(&storage))
            .await
            .unwrap();
        queue
            .enqueue_row("records", vec!["object".into(), "label".into()], row(false))
            .await
            .unwrap();
        let (key, mut batch) = queue.drain_batch(1).await.unwrap().remove(0);
        let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        let before = snapshot(&storage, Namespace::TimeseriesPending, &key).await;
        change_timeseries(&mut batch, change);
        assert!(
            queue.stamp(&tracker, &key, &batch).await.is_err(),
            "{change:?}"
        );
        assert_eq!(
            snapshot(&storage, Namespace::TimeseriesPending, &key).await,
            before,
            "{change:?}"
        );
        assert_eq!(
            storage.count(Namespace::TimeseriesPending).await.unwrap(),
            1
        );
        assert_eq!(
            tracker
                .last_assigned(stream_id_for(EngineKind::Timeseries, "records"))
                .await,
            0
        );
        assert_eq!(
            tracker
                .last_assigned(stream_id_for(EngineKind::Timeseries, "other"))
                .await,
            0
        );
    }
}
#[tokio::test]
async fn columnar_ack_rejects_changed_identity_and_preserves_pending_bytes_and_frontier() {
    for change in CHANGES {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let queue = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
        queue
            .enqueue_row("records", row(false), vec![3, 1, 2])
            .await
            .unwrap();
        let (key, mut batch) = queue.drain_batch(1).await.unwrap().remove(0);
        let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        let PendingStamp::Ready(seq) = queue.stamp(&tracker, &key, &batch).await.unwrap() else {
            panic!("entry retired");
        };
        batch.set_seq(seq);
        queue.mark_in_flight(&batch).await.unwrap();
        let mut changed = batch.clone();
        change_columnar(&mut changed, change);
        storage
            .put(Namespace::ColumnarPending, &key, &changed.encode().unwrap())
            .await
            .unwrap();
        let before = snapshot(&storage, Namespace::ColumnarPending, &key).await;
        assert!(
            queue
                .retire_applied(&tracker, batch.batch_id(), "records", seq)
                .await
                .is_err(),
            "{change:?}"
        );
        assert_eq!(
            snapshot(&storage, Namespace::ColumnarPending, &key).await,
            before,
            "{change:?}"
        );
        assert_eq!(storage.count(Namespace::ColumnarPending).await.unwrap(), 1);
        let stream = stream_id_for(EngineKind::Columnar, "records");
        assert_eq!(tracker.last_assigned(stream).await, seq);
        assert_eq!(tracker.last_acked(stream).await, 0);
    }
}
#[tokio::test]
async fn timeseries_ack_rejects_changed_identity_and_preserves_pending_bytes_and_frontier() {
    for change in CHANGES {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let queue = TimeseriesOutbound::open(Arc::clone(&storage))
            .await
            .unwrap();
        queue
            .enqueue_row("records", vec!["object".into(), "label".into()], row(false))
            .await
            .unwrap();
        let (key, mut batch) = queue.drain_batch(1).await.unwrap().remove(0);
        let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        let PendingStamp::Ready(seq) = queue.stamp(&tracker, &key, &batch).await.unwrap() else {
            panic!("entry retired");
        };
        batch.seq = seq;
        queue.mark_in_flight(&batch).await.unwrap();
        let mut changed = batch.clone();
        change_timeseries(&mut changed, change);
        storage
            .put(
                Namespace::TimeseriesPending,
                &key,
                &changed.encode().unwrap(),
            )
            .await
            .unwrap();
        let before = snapshot(&storage, Namespace::TimeseriesPending, &key).await;
        assert!(
            queue
                .retire_applied_ack(&tracker, batch.batch_id, "records", seq)
                .await
                .is_err(),
            "{change:?}"
        );
        assert_eq!(
            snapshot(&storage, Namespace::TimeseriesPending, &key).await,
            before,
            "{change:?}"
        );
        assert_eq!(
            storage.count(Namespace::TimeseriesPending).await.unwrap(),
            1
        );
        let stream = stream_id_for(EngineKind::Timeseries, "records");
        assert_eq!(tracker.last_assigned(stream).await, seq);
        assert_eq!(tracker.last_acked(stream).await, 0);
    }
}
