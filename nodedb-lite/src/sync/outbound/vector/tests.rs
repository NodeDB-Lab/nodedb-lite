// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::{error::LiteError, storage::pagedb_storage::PagedbStorageMem};
use std::sync::Arc;

async fn make_queue() -> VectorOutbound<PagedbStorageMem> {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    VectorOutbound::open(storage).await.unwrap()
}

#[tokio::test]
async fn enqueue_and_drain_inserts() {
    let q = make_queue().await;
    q.enqueue_insert("vecs", "v1", vec![1.0, 0.0], 2, "")
        .await
        .unwrap();
    q.enqueue_insert("vecs", "v2", vec![0.0, 1.0], 2, "")
        .await
        .unwrap();

    let pairs = q.drain_inserts(usize::MAX).await.unwrap();
    assert_eq!(pairs.len(), 2);
    assert_eq!(pairs[0].1.id, "v1");
    assert_eq!(pairs[1].1.id, "v2");
}

#[tokio::test]
async fn enqueue_and_drain_deletes() {
    let q = make_queue().await;
    q.enqueue_delete("vecs", "v1", "").await.unwrap();

    let pairs = q.drain_deletes(usize::MAX).await.unwrap();
    assert_eq!(pairs.len(), 1);
    assert_eq!(pairs[0].1.id, "v1");
}

#[tokio::test]
async fn ack_insert_keys_removes_entries() {
    let q = make_queue().await;
    q.enqueue_insert("vecs", "v1", vec![1.0], 1, "")
        .await
        .unwrap();
    q.enqueue_insert("vecs", "v2", vec![2.0], 1, "")
        .await
        .unwrap();

    let pairs = q.drain_inserts(1).await.unwrap();
    assert_eq!(pairs.len(), 1);
    let keys: Vec<Vec<u8>> = pairs.into_iter().map(|(k, _)| k).collect();
    q.ack_insert_keys(&keys).await.unwrap();

    assert_eq!(q.pending_insert_count().await.unwrap(), 1);
}

#[tokio::test]
async fn ack_delete_keys_removes_entries() {
    let q = make_queue().await;
    q.enqueue_delete("vecs", "v1", "").await.unwrap();
    q.enqueue_delete("vecs", "v2", "").await.unwrap();

    let pairs = q.drain_deletes(1).await.unwrap();
    assert_eq!(pairs.len(), 1);
    let keys: Vec<Vec<u8>> = pairs.into_iter().map(|(k, _)| k).collect();
    q.ack_delete_keys(&keys).await.unwrap();

    assert_eq!(q.pending_delete_count().await.unwrap(), 1);
}

#[tokio::test]
async fn insert_cap_returns_backpressure() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = VectorOutbound::open_with_cap(storage, 2).await.unwrap();
    q.enqueue_insert("vecs", "a", vec![1.0], 1, "")
        .await
        .unwrap();
    q.enqueue_insert("vecs", "b", vec![2.0], 1, "")
        .await
        .unwrap();
    let err = q
        .enqueue_insert("vecs", "c", vec![3.0], 1, "")
        .await
        .unwrap_err();
    assert!(matches!(err, LiteError::Backpressure { .. }));
}

#[tokio::test]
async fn delete_cap_returns_backpressure() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let q = VectorOutbound::open_with_cap(storage, 2).await.unwrap();
    q.enqueue_delete("vecs", "a", "").await.unwrap();
    q.enqueue_delete("vecs", "b", "").await.unwrap();
    let err = q.enqueue_delete("vecs", "c", "").await.unwrap_err();
    assert!(matches!(err, LiteError::Backpressure { .. }));
}

#[tokio::test]
async fn batch_ids_are_unique() {
    let q = make_queue().await;
    q.enqueue_insert("vecs", "a", vec![1.0], 1, "")
        .await
        .unwrap();
    q.enqueue_delete("vecs", "b", "").await.unwrap();
    q.enqueue_insert("vecs", "c", vec![2.0], 1, "")
        .await
        .unwrap();

    let inserts = q.drain_inserts(usize::MAX).await.unwrap();
    let deletes = q.drain_deletes(usize::MAX).await.unwrap();

    let mut all_ids: Vec<u64> = inserts.iter().map(|(_, e)| e.batch_id).collect();
    all_ids.extend(deletes.iter().map(|(_, e)| e.batch_id));
    let mut sorted = all_ids.clone();
    sorted.sort_unstable();
    sorted.dedup();
    assert_eq!(sorted.len(), all_ids.len(), "batch_ids must be unique");
    assert!(all_ids.iter().all(|&id| id > 0));
}

#[tokio::test]
async fn survives_reload() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    {
        let q = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
        q.enqueue_insert("vecs", "v1", vec![1.0], 1, "")
            .await
            .unwrap();
    }
    let q = VectorOutbound::open(Arc::clone(&storage)).await.unwrap();
    assert_eq!(q.pending_insert_count().await.unwrap(), 1);
    // new entry must not overwrite the existing key
    q.enqueue_insert("vecs", "v2", vec![2.0], 1, "")
        .await
        .unwrap();
    assert_eq!(q.pending_insert_count().await.unwrap(), 2);
}
