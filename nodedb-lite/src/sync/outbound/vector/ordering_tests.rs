// SPDX-License-Identifier: Apache-2.0

use nodedb_types::Namespace;
use std::sync::{Arc, atomic::Ordering};
#[cfg(not(target_arch = "wasm32"))]
use std::time::Duration;

use super::{
    PendingVectorDelete, PendingVectorInsert, PendingVectorOperation, VectorOutbound,
    recovery::HIGH_WATER_KEY, test_storage::InterruptedStorage,
};
use crate::storage::{engine::StorageEngine, pagedb_storage::PagedbStorageMem};

fn insert(batch_id: u64) -> Vec<u8> {
    zerompk::to_msgpack_vec(&PendingVectorInsert {
        batch_id,
        collection: "c".into(),
        id: "row".into(),
        vector: vec![1.0],
        dim: 1,
        field_name: String::new(),
        seq: 0,
    })
    .unwrap()
}

fn delete(batch_id: u64) -> Vec<u8> {
    zerompk::to_msgpack_vec(&PendingVectorDelete {
        batch_id,
        collection: "c".into(),
        id: "row".into(),
        field_name: String::new(),
        seq: 0,
    })
    .unwrap()
}

#[tokio::test]
async fn insert_delete_insert_uses_one_bounded_ordered_window() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(storage).await.unwrap();
    queue
        .enqueue_insert("c", "row", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("c", "row", "").await.unwrap();
    queue
        .enqueue_insert("c", "row", vec![2.0], 1, "")
        .await
        .unwrap();
    let operations = queue.drain_operations(2).await.unwrap();
    assert_eq!(operations.len(), 2);
    assert!(matches!(
        operations[0],
        PendingVectorOperation::Insert { .. }
    ));
    assert!(matches!(
        operations[1],
        PendingVectorOperation::Delete { .. }
    ));
    assert_eq!(
        operations
            .iter()
            .map(PendingVectorOperation::batch_id)
            .collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(queue.drain_operations(0).await.unwrap().len(), 0);
}

#[tokio::test]
async fn in_flight_prefix_counts_toward_the_shared_window() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(storage).await.unwrap();
    queue.enqueue_delete("c", "old", "").await.unwrap();
    for index in 0..20 {
        queue
            .enqueue_insert("c", &index.to_string(), vec![1.0], 1, "")
            .await
            .unwrap();
    }
    let prefix = queue.drain_operations(1).await.unwrap();
    queue
        .mark_delete_in_flight(prefix[0].batch_id(), prefix[0].durable_key().to_vec())
        .await;
    assert!(queue.drain_operations(1).await.unwrap().is_empty());
    let wider = queue.drain_operations(2).await.unwrap();
    assert_eq!(wider.len(), 1);
    assert_eq!(wider[0].batch_id(), 2);
    queue.clear_in_flight().await;
    assert_eq!(queue.drain_operations(1).await.unwrap()[0].batch_id(), 1);
}

#[tokio::test]
async fn insert_backlog_cannot_pass_a_later_delete() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(storage).await.unwrap();
    for index in 0..10 {
        queue
            .enqueue_insert("c", &index.to_string(), vec![1.0], 1, "")
            .await
            .unwrap();
    }
    queue.enqueue_delete("c", "row", "").await.unwrap();
    queue
        .enqueue_insert("c", "row", vec![2.0], 1, "")
        .await
        .unwrap();
    for expected in 1..=12 {
        let rows = queue.drain_operations(1).await.unwrap();
        assert_eq!(rows[0].batch_id(), expected);
        match &rows[0] {
            PendingVectorOperation::Insert { key, .. } => queue
                .ack_insert_keys(std::slice::from_ref(key))
                .await
                .unwrap(),
            PendingVectorOperation::Delete { key, .. } => queue
                .ack_delete_keys(std::slice::from_ref(key))
                .await
                .unwrap(),
        }
    }
}

#[tokio::test]
async fn acknowledged_batch_high_water_survives_empty_reopen() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue
        .enqueue_insert("c", "row", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("c", "row", "").await.unwrap();
    let rows = queue.drain_operations(2).await.unwrap();
    queue
        .ack_insert_keys(&[rows[0].durable_key().to_vec()])
        .await
        .unwrap();
    queue
        .ack_delete_keys(&[rows[1].durable_key().to_vec()])
        .await
        .unwrap();
    drop(queue);
    let queue = VectorOutbound::open(storage).await.unwrap();
    queue
        .enqueue_insert("c", "new", vec![2.0], 1, "")
        .await
        .unwrap();
    assert_eq!(queue.drain_operations(1).await.unwrap()[0].batch_id(), 3);
}

#[tokio::test]
async fn contradictory_pending_records_preserve_stored_bytes() {
    let cases = [
        vec![(
            Namespace::VectorInsertPending,
            1u64.to_be_bytes().to_vec(),
            insert(0),
        )],
        vec![(Namespace::VectorInsertPending, b"bad".to_vec(), insert(1))],
        vec![(
            Namespace::VectorInsertPending,
            1u64.to_be_bytes().to_vec(),
            b"bad".to_vec(),
        )],
        vec![
            (
                Namespace::VectorInsertPending,
                1u64.to_be_bytes().to_vec(),
                insert(1),
            ),
            (
                Namespace::VectorDeletePending,
                1u64.to_be_bytes().to_vec(),
                delete(1),
            ),
        ],
        vec![
            (
                Namespace::VectorInsertPending,
                1u64.to_be_bytes().to_vec(),
                insert(2),
            ),
            (
                Namespace::VectorInsertPending,
                2u64.to_be_bytes().to_vec(),
                insert(1),
            ),
        ],
        vec![(
            Namespace::VectorDeletePending,
            1u64.to_be_bytes().to_vec(),
            delete(u64::MAX),
        )],
        vec![(Namespace::Meta, HIGH_WATER_KEY.to_vec(), b"bad".to_vec())],
        vec![(
            Namespace::Meta,
            HIGH_WATER_KEY.to_vec(),
            u64::MAX.to_be_bytes().to_vec(),
        )],
        vec![
            (
                Namespace::Meta,
                HIGH_WATER_KEY.to_vec(),
                1u64.to_be_bytes().to_vec(),
            ),
            (
                Namespace::VectorDeletePending,
                1u64.to_be_bytes().to_vec(),
                delete(2),
            ),
        ],
    ];
    for records in cases {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        for (namespace, key, value) in &records {
            storage.put(*namespace, key, value).await.unwrap();
        }
        assert!(VectorOutbound::open(Arc::clone(&storage)).await.is_err());
        for (namespace, key, value) in records {
            assert_eq!(
                storage.get(namespace, &key).await.unwrap().as_deref(),
                Some(value.as_slice())
            );
        }
    }
}

#[tokio::test]
async fn concurrent_kinds_remain_strictly_ordered() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(storage).await.unwrap();
    let (a, b, c) = tokio::join!(
        queue.enqueue_insert("c", "a", vec![1.0], 1, ""),
        queue.enqueue_delete("c", "b", ""),
        queue.enqueue_insert("c", "c", vec![1.0], 1, "")
    );
    a.unwrap();
    b.unwrap();
    c.unwrap();
    assert_eq!(
        queue
            .drain_operations(3)
            .await
            .unwrap()
            .iter()
            .map(PendingVectorOperation::batch_id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3]
    );
}

#[tokio::test]
async fn rejected_enqueue_reuses_only_proven_absent_identity() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    storage.mode.store(1, Ordering::SeqCst);
    assert!(queue.enqueue_delete("c", "row", "").await.is_err());
    assert_eq!(
        storage.get(Namespace::Meta, HIGH_WATER_KEY).await.unwrap(),
        None
    );
    queue
        .enqueue_insert("c", "row", vec![1.0], 1, "")
        .await
        .unwrap();
    assert_eq!(queue.drain_operations(1).await.unwrap()[0].batch_id(), 1);
}

#[tokio::test]
async fn post_commit_error_resolves_payload_and_high_water_together() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    storage.mode.store(2, Ordering::SeqCst);
    queue.enqueue_delete("c", "row", "").await.unwrap();
    assert_eq!(
        storage.get(Namespace::Meta, HIGH_WATER_KEY).await.unwrap(),
        Some(1u64.to_be_bytes().to_vec())
    );
    assert_eq!(queue.drain_operations(1).await.unwrap()[0].batch_id(), 1);
    queue
        .enqueue_insert("c", "row", vec![1.0], 1, "")
        .await
        .unwrap();
    assert_eq!(queue.drain_operations(2).await.unwrap()[1].batch_id(), 2);
}

#[tokio::test]
async fn unreadable_outcome_fences_new_admission_and_drain_until_reopen() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    storage.mode.store(5, Ordering::SeqCst);
    assert!(queue.enqueue_delete("c", "row", "").await.is_err());
    storage.unreadable.store(false, Ordering::SeqCst);
    assert!(
        queue
            .enqueue_insert("c", "row", vec![1.0], 1, "")
            .await
            .is_err()
    );
    assert!(queue.drain_operations(1).await.is_err());
    drop(queue);
    let queue = VectorOutbound::open(storage).await.unwrap();
    assert_eq!(queue.drain_operations(1).await.unwrap()[0].batch_id(), 1);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn cancellation_keeps_enqueue_owned_before_and_after_commit() {
    for mode in [3, 4] {
        let storage = Arc::new(InterruptedStorage::new().await);
        let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
        storage.mode.store(mode, Ordering::SeqCst);
        let task = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.enqueue_insert("c", "row", vec![1.0], 1, "").await })
        };
        storage.entered.notified().await;
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        let mut later = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.enqueue_delete("c", "row", "").await })
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut later)
                .await
                .is_err()
        );
        storage.release.notify_one();
        later.await.unwrap().unwrap();
        assert_eq!(
            queue
                .drain_operations(2)
                .await
                .unwrap()
                .iter()
                .map(PendingVectorOperation::batch_id)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
    }
}

#[tokio::test]
async fn recovery_merges_multiple_pages_without_reusing_batch_ids() {
    use crate::storage::engine::WriteOp;
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let mut writes = (1u64..=600)
        .map(|id| WriteOp::Put {
            ns: Namespace::VectorInsertPending,
            key: id.to_be_bytes().to_vec(),
            value: insert(id * 2),
        })
        .collect::<Vec<_>>();
    writes.push(WriteOp::Put {
        ns: Namespace::VectorDeletePending,
        key: 1u64.to_be_bytes().to_vec(),
        value: delete(1199),
    });
    storage.batch_write(&writes).await.unwrap();
    let queue = VectorOutbound::open(storage).await.unwrap();
    queue
        .enqueue_insert("c", "new", vec![2.0], 1, "")
        .await
        .unwrap();
    let operations = queue.drain_operations(1000).await.unwrap();
    assert_eq!(operations.len(), 602);
    assert!(
        operations
            .windows(2)
            .all(|pair| pair[0].batch_id() < pair[1].batch_id())
    );
    assert_eq!(operations.last().unwrap().batch_id(), 1201);
}

#[tokio::test]
async fn reopen_preserves_nonzero_stream_sequences() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue
        .enqueue_insert("c", "row", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("c", "row", "").await.unwrap();
    let rows = queue.drain_operations(2).await.unwrap();
    for (index, row) in rows.iter().enumerate() {
        storage
            .put(
                row.namespace(),
                row.durable_key(),
                &row.encode_with_seq(index as u64 + 5).unwrap(),
            )
            .await
            .unwrap();
    }
    // Stamped pending records retain the frontier written by atomic stamping.
    let tracker = crate::sync::stream_seq::StreamSeqTracker::load(Arc::clone(&storage))
        .await
        .unwrap();
    let stream_id =
        nodedb_types::sync::wire::stream_id_for(nodedb_types::sync::wire::EngineKind::Vector, "c");
    tracker.record_ack(stream_id, 6).await.unwrap();
    tracker.next_seq(stream_id).await.unwrap();
    tracker.next_seq(stream_id).await.unwrap();
    drop(queue);
    let queue = VectorOutbound::open(storage).await.unwrap();
    assert_eq!(
        queue
            .drain_operations(2)
            .await
            .unwrap()
            .iter()
            .map(PendingVectorOperation::seq)
            .collect::<Vec<_>>(),
        vec![5, 6]
    );
}

#[tokio::test]
async fn ack_lookup_retains_ownership_until_exact_completion() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = VectorOutbound::open(storage).await.unwrap();
    queue.enqueue_delete("c", "row", "").await.unwrap();
    let rows = queue.drain_operations(1).await.unwrap();
    let operation = &rows[0];
    queue
        .mark_delete_in_flight(operation.batch_id(), operation.durable_key().to_vec())
        .await;
    assert!(
        queue
            .in_flight_operation(operation.batch_id(), operation.namespace())
            .await
            .unwrap()
            .is_some()
    );
    queue
        .complete_in_flight(operation.batch_id(), operation.namespace(), b"wrong key")
        .await
        .unwrap();
    assert!(queue.drain_operations(1).await.unwrap().is_empty());
    queue
        .complete_in_flight(
            operation.batch_id(),
            operation.namespace(),
            operation.durable_key(),
        )
        .await
        .unwrap();
    assert_eq!(queue.drain_operations(1).await.unwrap().len(), 1);
}
