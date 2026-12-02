// SPDX-License-Identifier: Apache-2.0

use std::{
    sync::{Arc, atomic::Ordering},
    time::Duration,
};

use super::{
    PendingVectorDelete, PendingVectorInsert, PendingVectorOperation, VectorOutbound,
    test_storage::InterruptedStorage,
};
use crate::{
    engine::fts::critical::CriticalCommits,
    error::LiteError,
    storage::{
        engine::StorageEngine,
        publish_hook::RecordedHook,
        source_receipt::{SourceOutcome, SourceReceipt},
    },
};

fn insert(id: &str) -> PendingVectorOperation {
    PendingVectorOperation::Insert {
        key: Vec::new(),
        entry: PendingVectorInsert {
            batch_id: 0,
            collection: "vectors".into(),
            id: id.into(),
            vector: vec![1.0, 2.0],
            dim: 2,
            field_name: "embedding".into(),
            seq: 0,
        },
    }
}

fn delete(id: &str) -> PendingVectorOperation {
    PendingVectorOperation::Delete {
        key: Vec::new(),
        entry: PendingVectorDelete {
            batch_id: 0,
            collection: "vectors".into(),
            id: id.into(),
            field_name: "embedding".into(),
            seq: 0,
        },
    }
}

#[tokio::test]
async fn repeated_source_entries_preserve_order_counts_and_reopen_identity() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    let mut prepared = queue
        .prepare_entries(vec![insert("a"), delete("a"), insert("a"), delete("b")])
        .await
        .unwrap();
    assert_eq!(
        storage
            .count(nodedb_types::Namespace::VectorInsertPending)
            .await
            .unwrap(),
        0
    );
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 2);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 2);
    let rows = queue.drain_operations(10).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(PendingVectorOperation::batch_id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
    assert!(matches!(rows[1], PendingVectorOperation::Delete { .. }));
    assert_eq!(rows[0].durable_key(), rows[1].durable_key());
    queue.seal_and_drain().await;
    let reopened = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    assert_eq!(reopened.pending_insert_count().await.unwrap(), 2);
    assert_eq!(reopened.pending_delete_count().await.unwrap(), 2);
    let mut prepared = reopened
        .prepare_entries(vec![insert("later")])
        .await
        .unwrap();
    storage.batch_write(&prepared.take_writes()).await.unwrap();
    prepared.publish();
    assert_eq!(
        reopened.drain_operations(10).await.unwrap()[4].batch_id(),
        5
    );
}

#[tokio::test]
async fn capacity_checks_each_kind_and_rejects_the_whole_statement() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    assert!(matches!(
        queue
            .prepare_entries(vec![insert("a"), insert("b"), delete("c")])
            .await,
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    let mut prepared = queue
        .prepare_entries(vec![insert("a"), delete("b")])
        .await
        .unwrap();
    storage.batch_write(&prepared.take_writes()).await.unwrap();
    prepared.publish();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
    assert!(matches!(
        queue.prepare_entries(vec![delete("c")]).await,
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(queue.drain_operations(10).await.unwrap()[0].batch_id(), 1);
}

#[tokio::test]
async fn discarded_entries_preserve_counters_and_capacity() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    drop(
        queue
            .prepare_entries(vec![insert("discarded")])
            .await
            .unwrap(),
    );
    let prepared = queue
        .prepare_entries(vec![insert("aborted")])
        .await
        .unwrap();
    prepared.abort();
    let mut prepared = queue.prepare_entries(vec![insert("kept")]).await.unwrap();
    storage.batch_write(&prepared.take_writes()).await.unwrap();
    prepared.publish();
    assert_eq!(queue.drain_operations(10).await.unwrap()[0].batch_id(), 1);
}

#[tokio::test]
async fn receipt_distinguishes_committed_error_and_absent_source_batches() {
    for mode in [1, 2] {
        let storage = Arc::new(InterruptedStorage::new().await);
        let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
        let commits = Arc::new(CriticalCommits::default());
        let receipt = SourceReceipt::prepare(&*storage, &commits).await.unwrap();
        let mut prepared = queue
            .prepare_entries(vec![insert("a"), delete("b")])
            .await
            .unwrap();
        let mut writes = prepared.take_writes();
        writes.push(receipt.write());
        prepared.before_io();
        storage.mode.store(mode, Ordering::SeqCst);
        match receipt
            .persist_published(&*storage, &writes, &mut RecordedHook::default())
            .await
        {
            SourceOutcome::Committed => prepared.publish(),
            SourceOutcome::Absent(_) => prepared.abort(),
            SourceOutcome::Unknown(_) => panic!("source outcome unexpectedly unresolved"),
        }
        receipt.resolved();
        let expected = u64::from(mode == 2);
        assert_eq!(queue.pending_insert_count().await.unwrap(), expected);
        assert_eq!(queue.pending_delete_count().await.unwrap(), expected);
        let reopened = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
        assert_eq!(reopened.pending_insert_count().await.unwrap(), expected);
    }
}

#[tokio::test]
async fn ack_waiting_after_capture_does_not_get_overwritten_by_publication() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
    queue
        .enqueue_insert("vectors", "old", vec![1.0, 2.0], 2, "embedding")
        .await
        .unwrap();
    let old = queue.drain_operations(10).await.unwrap().remove(0);
    let mut prepared = queue.prepare_entries(vec![insert("new")]).await.unwrap();
    let ack = {
        let queue = Arc::clone(&queue);
        let key = old.durable_key().to_vec();
        tokio::spawn(async move { queue.ack_insert_keys(&[key]).await })
    };
    tokio::task::yield_now().await;
    assert!(!ack.is_finished());
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    ack.await.unwrap().unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    let reopened = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    let rows = reopened.drain_operations(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].batch_id(), 2);
}

#[tokio::test]
async fn unknown_receipt_wakes_waiters_and_recovers_only_after_close() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
    let commits = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&*storage, &commits).await.unwrap();
    let mut prepared = queue
        .prepare_entries(vec![insert("a"), delete("b")])
        .await
        .unwrap();
    let waiter = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move { queue.pending_insert_count().await })
    };
    tokio::task::yield_now().await;
    assert!(!waiter.is_finished());
    let mut writes = prepared.take_writes();
    writes.push(receipt.write());
    storage.mode.store(5, Ordering::SeqCst);
    prepared.before_io();
    assert!(matches!(
        receipt
            .persist_published(&*storage, &writes, &mut RecordedHook::default())
            .await,
        SourceOutcome::Unknown(_)
    ));
    prepared.fence_unknown();
    assert!(
        tokio::time::timeout(Duration::from_secs(1), waiter)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    assert!(queue.pending_delete_count().await.is_err());
    assert!(queue.drain_operations(10).await.is_err());
    assert!(
        queue
            .prepare_entries(vec![insert("rejected")])
            .await
            .is_err()
    );
    queue.seal();
    prepared.abandon();
    receipt.resolved();
    queue.seal_and_drain().await;
    storage.unreadable.store(false, Ordering::SeqCst);
    let reopened = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    assert_eq!(reopened.pending_insert_count().await.unwrap(), 1);
    assert_eq!(reopened.pending_delete_count().await.unwrap(), 1);
}

#[tokio::test]
async fn armed_drop_fences_until_reopen_without_publishing_counts() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    let mut prepared = queue.prepare_entries(vec![insert("a")]).await.unwrap();
    prepared.before_io();
    drop(prepared);
    assert!(queue.pending_insert_count().await.is_err());
    assert!(queue.drain_operations(0).await.is_err());
    let reopened = VectorOutbound::open(storage).await.unwrap();
    assert_eq!(reopened.pending_insert_count().await.unwrap(), 0);
}

#[tokio::test]
async fn sequence_stamped_after_capture_survives_source_publication() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue
        .enqueue_insert("vectors", "old", vec![1.0, 2.0], 2, "embedding")
        .await
        .unwrap();
    let old = queue.drain_operations(10).await.unwrap().remove(0);
    let mut prepared = queue.prepare_entries(vec![delete("new")]).await.unwrap();
    let tracker = crate::sync::stream_seq::StreamSeqTracker::load(Arc::clone(&storage))
        .await
        .unwrap();
    let encode = old.clone();
    tracker
        .stamp_pending(
            nodedb_types::sync::wire::stream_id_for(
                nodedb_types::sync::wire::EngineKind::Vector,
                "vectors",
            ),
            old.namespace(),
            old.durable_key().to_vec(),
            move |seq| encode.encode_with_seq(seq),
            move |payload| {
                Ok(PendingVectorOperation::decode(
                    old.namespace(),
                    old.durable_key().to_vec(),
                    payload,
                )?
                .seq())
            },
        )
        .await
        .unwrap();
    let writes = prepared.take_writes();
    prepared.before_io();
    storage.batch_write(&writes).await.unwrap();
    prepared.publish();
    let reopened = VectorOutbound::open(storage).await.unwrap();
    let rows = reopened.drain_operations(10).await.unwrap();
    assert_eq!(rows[0].seq(), 1);
    assert_eq!(rows[1].seq(), 0);
    assert_eq!(reopened.pending_insert_count().await.unwrap(), 1);
    assert_eq!(reopened.pending_delete_count().await.unwrap(), 1);
}

#[tokio::test]
async fn cancelled_caller_leaves_owned_source_receipt_and_queue_publication_running() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
    let commits = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&*storage, &commits).await.unwrap();
    let registration = commits.register().unwrap();
    let mut prepared = queue
        .prepare_entries(vec![insert("a"), delete("b")])
        .await
        .unwrap();
    let mut writes = prepared.take_writes();
    writes.push(receipt.write());
    storage.mode.store(3, Ordering::SeqCst);
    let (send, receive) = tokio::sync::oneshot::channel();
    let task = {
        let storage = Arc::clone(&storage);
        tokio::spawn(async move {
            let _registration = registration;
            prepared.before_io();
            assert!(matches!(
                receipt
                    .persist_published(&*storage, &writes, &mut RecordedHook::default())
                    .await,
                SourceOutcome::Committed
            ));
            prepared.publish();
            receipt.resolved();
            let _ = send.send(());
        })
    };
    storage.entered.notified().await;
    drop(receive);
    storage.release.notify_one();
    task.await.unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
}
