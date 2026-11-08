// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;
#[cfg(not(target_arch = "wasm32"))]
use std::sync::atomic::Ordering;

use super::{VectorOutbound, test_storage::InterruptedStorage};

#[tokio::test]
async fn sealing_rejects_new_operations_and_remains_idempotent() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = VectorOutbound::open(storage).await.unwrap();
    queue.enqueue_delete("c", "before", "").await.unwrap();
    queue.seal();
    assert!(
        queue
            .enqueue_insert("c", "after", vec![1.0], 1, "")
            .await
            .is_err()
    );
    assert!(queue.enqueue_delete("c", "after", "").await.is_err());
    queue.seal_and_drain().await;
    queue.seal_and_drain().await;
    assert_eq!(queue.drain_operations(10).await.unwrap().len(), 1);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn drain_waits_for_cancelled_callers_owned_enqueue() {
    use std::time::Duration;
    for mode in [3, 4] {
        let storage = Arc::new(InterruptedStorage::new().await);
        let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
        storage.mode.store(mode, Ordering::SeqCst);
        let enqueue = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.enqueue_insert("c", "row", vec![1.0], 1, "").await })
        };
        storage.entered.notified().await;
        enqueue.abort();
        assert!(enqueue.await.unwrap_err().is_cancelled());
        let mut drain = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.seal_and_drain().await })
        };
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut drain)
                .await
                .is_err()
        );
        assert!(queue.enqueue_delete("c", "later", "").await.is_err());
        drain.abort();
        assert!(drain.await.unwrap_err().is_cancelled());
        assert!(queue.enqueue_delete("c", "later", "").await.is_err());
        storage.release.notify_one();
        queue.seal_and_drain().await;
        drop(queue);
        let reopened = VectorOutbound::open(storage).await.unwrap();
        assert_eq!(reopened.drain_operations(10).await.unwrap().len(), 1);
        reopened.enqueue_delete("c", "new", "").await.unwrap();
        assert_eq!(
            reopened.drain_operations(10).await.unwrap()[1].batch_id(),
            2
        );
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn drain_waits_for_owned_ack_lookup_after_caller_cancellation() {
    use nodedb_types::Namespace;
    use std::time::Duration;
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(VectorOutbound::open(Arc::clone(&storage)).await.unwrap());
    queue.enqueue_delete("c", "row", "").await.unwrap();
    let operations = queue.drain_operations(1).await.unwrap();
    queue
        .mark_delete_in_flight(1, operations[0].durable_key().to_vec())
        .await;
    storage.pause_pending_get.store(true, Ordering::SeqCst);
    let caller = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move {
            let admission = queue.admit_ack().await.unwrap();
            let (send, receive) = tokio::sync::oneshot::channel();
            crate::runtime::spawn(async move {
                let _admission = admission;
                let result = queue
                    .in_flight_operation(1, Namespace::VectorDeletePending)
                    .await;
                let _ = send.send(result);
            });
            receive.await.unwrap()
        })
    };
    storage.entered.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    let mut drain = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move { queue.seal_and_drain().await })
    };
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut drain)
            .await
            .is_err()
    );
    assert!(queue.admit_ack().await.is_err());
    storage.release.notify_one();
    drain.await.unwrap();
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
}
