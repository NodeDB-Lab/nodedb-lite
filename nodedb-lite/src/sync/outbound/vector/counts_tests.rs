// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, atomic::Ordering};

use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};

use super::{
    PendingVectorInsert, PendingVectorOperation, VectorOutbound, test_storage::InterruptedStorage,
};
use crate::{
    error::LiteError,
    storage::engine::StorageEngine,
    sync::stream_seq::{PendingStamp, StreamSeqTracker},
};

async fn ready_insert(
    queue: &VectorOutbound<InterruptedStorage>,
    tracker: &StreamSeqTracker<InterruptedStorage>,
) -> PendingVectorOperation {
    queue
        .enqueue_insert("c", "row", vec![1.0], 1, "")
        .await
        .unwrap();
    let mut operation = queue.drain_operations(1000).await.unwrap().pop().unwrap();
    let candidate = operation.clone();
    let stamped = tracker
        .stamp_pending(
            stream_id_for(EngineKind::Vector, "c"),
            operation.namespace(),
            operation.durable_key().to_vec(),
            move |seq| candidate.encode_with_seq(seq),
            |bytes| {
                zerompk::from_msgpack::<PendingVectorInsert>(bytes)
                    .map(|entry| entry.seq)
                    .map_err(|error| LiteError::Serialization {
                        detail: error.to_string(),
                    })
            },
        )
        .await
        .unwrap();
    let PendingStamp::Ready(seq) = stamped else {
        panic!("pending insert disappeared");
    };
    operation.set_seq(seq);
    queue
        .mark_insert_in_flight(operation.batch_id(), operation.durable_key().to_vec())
        .await;
    operation
}

async fn retire(
    queue: &VectorOutbound<InterruptedStorage>,
    tracker: &StreamSeqTracker<InterruptedStorage>,
    operation: &PendingVectorOperation,
) -> Result<(), LiteError> {
    queue
        .retire_ack(
            tracker,
            operation.namespace(),
            operation.batch_id(),
            operation.collection(),
            operation.seq(),
        )
        .await
}

fn assert_no_queue_scans(storage: &InterruptedStorage) {
    assert_eq!(storage.count_calls.load(Ordering::SeqCst), 0);
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 0);
    assert_eq!(storage.key_scans.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn filling_and_reading_a_backlog_uses_cached_capacity_counts() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 600)
        .await
        .unwrap();
    storage.reset_reads();
    for index in 0..600 {
        queue
            .enqueue_insert("c", &index.to_string(), vec![1.0; 64], 64, "")
            .await
            .unwrap();
    }
    assert_eq!(queue.pending_insert_count().await.unwrap(), 600);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
    assert!(
        queue
            .enqueue_insert("c", "full", vec![1.0], 1, "")
            .await
            .is_err()
    );
    assert_no_queue_scans(&storage);
    drop(queue);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 600)
        .await
        .unwrap();
    storage.reset_reads();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 600);
    assert!(
        queue
            .enqueue_insert("c", "full", vec![1.0], 1, "")
            .await
            .is_err()
    );
    queue.enqueue_delete("c", "row", "").await.unwrap();
    assert_no_queue_scans(&storage);
}

#[tokio::test]
async fn terminal_duplicate_and_unknown_acknowledgements_do_not_double_decrement() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let operation = ready_insert(&queue, &tracker).await;
    storage.reset_reads();
    retire(&queue, &tracker, &operation).await.unwrap();
    retire(&queue, &tracker, &operation).await.unwrap();
    queue
        .retire_ack(&tracker, Namespace::VectorInsertPending, 999, "c", 999)
        .await
        .unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    queue
        .enqueue_insert("c", "next", vec![2.0], 1, "")
        .await
        .unwrap();
    queue.clear_in_flight().await;
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    assert!(
        queue
            .enqueue_insert("c", "full", vec![3.0], 1, "")
            .await
            .is_err()
    );
    assert_no_queue_scans(&storage);
}

#[tokio::test]
async fn rejected_retirement_refreshes_only_keys_before_reusing_capacity() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 600)
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let operation = ready_insert(&queue, &tracker).await;
    for index in 1..600 {
        queue
            .enqueue_insert("c", &index.to_string(), vec![1.0], 1, "")
            .await
            .unwrap();
    }
    storage.reset_reads();
    storage.mode.store(1, Ordering::SeqCst);
    assert!(retire(&queue, &tracker, &operation).await.is_err());
    assert_eq!(queue.pending_insert_count().await.unwrap(), 600);
    assert!(storage.key_scans.load(Ordering::SeqCst) >= 3);
    assert_eq!(storage.key_scan_limit.load(Ordering::SeqCst), 256);
    assert_eq!(storage.count_calls.load(Ordering::SeqCst), 0);
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 0);
    storage.reset_reads();
    assert!(
        queue
            .enqueue_insert("c", "full", vec![1.0], 1, "")
            .await
            .is_err()
    );
    retire(&queue, &tracker, &operation).await.unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 599);
    queue
        .enqueue_insert("c", "next", vec![1.0], 1, "")
        .await
        .unwrap();
    assert_no_queue_scans(&storage);
}

#[tokio::test]
async fn post_commit_retirement_error_publishes_one_cached_decrement() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let operation = ready_insert(&queue, &tracker).await;
    storage.reset_reads();
    storage.mode.store(2, Ordering::SeqCst);
    retire(&queue, &tracker, &operation).await.unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    retire(&queue, &tracker, &operation).await.unwrap();
    queue
        .enqueue_insert("c", "next", vec![1.0], 1, "")
        .await
        .unwrap();
    assert_no_queue_scans(&storage);
}

#[tokio::test]
async fn unknown_retirement_outcome_refreshes_keys_after_storage_recovers() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let operation = ready_insert(&queue, &tracker).await;
    storage.mode.store(5, Ordering::SeqCst);
    assert!(retire(&queue, &tracker, &operation).await.is_err());
    storage.unreadable.store(false, Ordering::SeqCst);
    storage.reset_reads();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    assert_eq!(storage.key_scans.load(Ordering::SeqCst), 1);
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 0);
    assert_eq!(storage.count_calls.load(Ordering::SeqCst), 0);
    queue
        .enqueue_insert("c", "new", vec![1.0], 1, "")
        .await
        .unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
}

#[tokio::test]
async fn mapped_missing_record_invalidates_count_without_decrement_guessing() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let operation = ready_insert(&queue, &tracker).await;
    storage
        .inner
        .delete(operation.namespace(), operation.durable_key())
        .await
        .unwrap();
    storage.reset_reads();
    retire(&queue, &tracker, &operation).await.unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    assert_eq!(storage.key_scans.load(Ordering::SeqCst), 1);
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn already_absent_retirement_refreshes_instead_of_decrementing() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    let operation = ready_insert(&queue, &tracker).await;
    tracker
        .record_ack(stream_id_for(EngineKind::Vector, "c"), operation.seq())
        .await
        .unwrap();
    storage
        .delete_after_pending_get
        .store(true, Ordering::SeqCst);
    storage.reset_reads();
    retire(&queue, &tracker, &operation).await.unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    assert_eq!(storage.key_scans.load(Ordering::SeqCst), 1);
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 0);
    storage.reset_reads();
    retire(&queue, &tracker, &operation).await.unwrap();
    assert_no_queue_scans(&storage);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn interrupted_retirement_task_fences_cached_capacity_until_reopen() {
    for mode in [6, 7] {
        let storage = Arc::new(InterruptedStorage::new().await);
        let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
        let tracker = Arc::new(StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap());
        let operation = ready_insert(&queue, &tracker).await;
        storage.mode.store(mode, Ordering::SeqCst);
        assert!(matches!(
            retire(&queue, &tracker, &operation).await,
            Err(LiteError::JoinError { .. })
        ));
        assert!(queue.pending_insert_count().await.is_err());
        assert!(queue.enqueue_delete("c", "new", "").await.is_err());
        drop(queue);
        let reopened = VectorOutbound::open(storage).await.unwrap();
        assert_eq!(
            reopened.pending_insert_count().await.unwrap(),
            u64::from(mode == 6)
        );
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn interrupted_lookup_fences_cached_capacity_until_reopen() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
    let tracker = Arc::new(StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap());
    let operation = ready_insert(&queue, &tracker).await;
    storage.panic_pending_get.store(true, Ordering::SeqCst);
    let task = {
        let queue = Arc::clone(&queue);
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move { retire(&queue, &tracker, &operation).await })
    };
    assert!(task.await.unwrap_err().is_panic());
    assert!(queue.pending_insert_count().await.is_err());
    drop(queue);
    let reopened = VectorOutbound::open(storage).await.unwrap();
    assert_eq!(reopened.pending_insert_count().await.unwrap(), 1);
}
