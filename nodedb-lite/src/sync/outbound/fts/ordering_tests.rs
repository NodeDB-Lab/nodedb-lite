// SPDX-License-Identifier: Apache-2.0

//! Cross-kind order, private barriers, and durable counter ownership.

use super::{
    FtsOutbound, FtsPreparedBatch, PendingFtsDelete, PendingFtsIndex, PendingFtsOperation,
};
use crate::{
    error::LiteError,
    storage::{engine::StorageEngine, pagedb_storage::PagedbStorageMem},
};
use nodedb_types::Namespace;
use std::sync::Arc;

fn fields(text: &str) -> Vec<(String, String)> {
    vec![("body".into(), text.into())]
}
fn document(id: &str) -> Vec<(String, Vec<(String, String)>)> {
    vec![(id.into(), fields(id))]
}
async fn queue(cap: usize) -> (Arc<PagedbStorageMem>, FtsOutbound<PagedbStorageMem>) {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), cap)
        .await
        .unwrap();
    (storage, queue)
}
#[tokio::test]
async fn index_delete_order_uses_one_window_before_in_flight_filtering() {
    let (_, queue) = queue(8).await;
    queue.stage_delete("docs", "first").unwrap();
    queue
        .stage_index("docs", "second", fields("second"))
        .unwrap();
    queue.stage_delete("docs", "third").unwrap();
    let rows = queue.drain_operations(2).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(matches!(&rows[0],PendingFtsOperation::Delete { entry,.. } if entry.doc_id == "first"));
    assert!(matches!(&rows[1],PendingFtsOperation::Index { entry,.. } if entry.doc_id == "second"));
    queue.mark_operation_in_flight(&rows[0]).await.unwrap();
    queue.mark_operation_in_flight(&rows[1]).await.unwrap();
    assert!(queue.drain_operations(2).await.unwrap().is_empty());
    queue.clear_in_flight().await;
    assert_eq!(queue.drain_operations(3).await.unwrap().len(), 3);
}
#[tokio::test]
async fn private_barrier_preserves_staged_predecessors_and_later_admission() {
    let (storage, queue) = queue(8).await;
    queue.stage_delete("docs", "before").unwrap();
    let contribution = queue
        .prepare_document_entries("docs", &document("source"))
        .await
        .unwrap();
    queue.stage_delete("docs", "after").unwrap();
    queue.flush_staging().await.unwrap();
    let prefix = queue.drain_operations(8).await.unwrap();
    assert_eq!(prefix.len(), 1);
    let mut batch = FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    let writes = batch.take_writes();
    batch.before_io();
    queue
        .stage_index("docs", "during", fields("during"))
        .unwrap();
    storage.batch_write(&writes).await.unwrap();
    assert_eq!(queue.drain_operations(8).await.unwrap().len(), 1);
    batch.publish();
    let operations = queue.drain_operations(8).await.unwrap();
    assert_eq!(
        operations
            .iter()
            .map(PendingFtsOperation::batch_id)
            .collect::<Vec<_>>(),
        vec![1, 2, 3, 4]
    );
}
#[tokio::test]
async fn source_abort_releases_private_capacity_and_keeps_staged_prefix() {
    let (_, queue) = queue(2).await;
    queue
        .stage_index("docs", "staged", fields("staged"))
        .unwrap();
    let contribution = queue
        .prepare_document_entries("docs", &document("discarded"))
        .await
        .unwrap();
    assert!(matches!(
        queue.stage_index("docs", "overflow", fields("overflow")),
        Err(LiteError::Backpressure { .. })
    ));
    let batch = FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    batch.abort();
    queue.stage_index("docs", "kept", fields("kept")).unwrap();
    let rows = queue.drain_indexes(8).await.unwrap();
    assert_eq!(
        rows.iter()
            .map(|(_, entry)| entry.doc_id.as_str())
            .collect::<Vec<_>>(),
        vec!["staged", "kept"]
    );
}
#[tokio::test]
async fn full_retirement_and_reopen_preserve_global_batch_high_water() {
    let (storage, queue) = queue(2).await;
    queue.stage_index("docs", "one", fields("one")).unwrap();
    queue.stage_delete("docs", "two").unwrap();
    let rows = queue.drain_operations(8).await.unwrap();
    queue
        .ack_index_keys(&[rows[0].durable_key().to_vec()])
        .await
        .unwrap();
    queue
        .ack_delete_keys(&[rows[1].durable_key().to_vec()])
        .await
        .unwrap();
    assert_eq!(
        storage
            .get(Namespace::Meta, super::recovery::HIGH_WATER_KEY)
            .await
            .unwrap(),
        Some(2u64.to_be_bytes().to_vec())
    );
    drop(queue);
    let queue = FtsOutbound::open(storage).await.unwrap();
    queue.stage_delete("docs", "three").unwrap();
    assert_eq!(queue.drain_operations(8).await.unwrap()[0].batch_id(), 3);
}
#[tokio::test]
async fn source_high_water_never_regresses_after_an_earlier_reservation() {
    let (storage, queue) = queue(8).await;
    let contribution = queue
        .prepare_document_entries("docs", &document("source"))
        .await
        .unwrap();
    queue.stage_delete("docs", "later").unwrap();
    let mut batch = FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    let writes = batch.take_writes();
    batch.before_io();
    storage.batch_write(&writes).await.unwrap();
    batch.publish();
    assert_eq!(
        storage
            .get(Namespace::Meta, super::recovery::HIGH_WATER_KEY)
            .await
            .unwrap(),
        Some(2u64.to_be_bytes().to_vec())
    );
    queue.flush_staging().await.unwrap();
    assert_eq!(
        storage
            .get(Namespace::Meta, super::recovery::HIGH_WATER_KEY)
            .await
            .unwrap(),
        Some(2u64.to_be_bytes().to_vec())
    );
}
#[tokio::test]
async fn armed_participant_drop_fences_while_unarmed_abort_releases_admission() {
    let (_, queue) = queue(8).await;
    let contribution = queue
        .prepare_document_entries("docs", &document("first"))
        .await
        .unwrap();
    let batch = FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    drop(batch);
    queue.stage_delete("docs", "healthy").unwrap();
    let contribution = queue
        .prepare_document_entries("docs", &document("second"))
        .await
        .unwrap();
    let mut batch = FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    batch.before_io();
    assert!(queue.stage_delete("docs", "during").is_ok());
    drop(batch);
    assert!(matches!(
        queue.stage_delete("docs", "fenced"),
        Err(LiteError::Storage { .. })
    ));
    assert!(matches!(
        queue.drain_operations(8).await,
        Err(LiteError::Storage { .. })
    ));
}
#[tokio::test]
async fn sealed_unknown_abandon_never_publishes_private_or_staged_entries() {
    let (storage, queue) = queue(8).await;
    queue.stage_delete("docs", "staged").unwrap();
    let contribution = queue
        .prepare_document_entries("docs", &document("source"))
        .await
        .unwrap();
    let mut batch = FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    batch.before_io();
    batch.fence_unknown();
    queue.seal();
    batch.abandon();
    queue.seal_and_drain().await;
    let reopened = FtsOutbound::open(storage).await.unwrap();
    assert!(reopened.drain_operations(8).await.unwrap().is_empty());
}
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn later_source_binding_waits_until_an_earlier_private_reservation_releases() {
    let (_, queue) = queue(8).await;
    let first = queue
        .prepare_document_entries("docs", &document("first"))
        .await
        .unwrap();
    let second = queue
        .prepare_document_entries("docs", &document("second"))
        .await
        .unwrap();
    let waiting = tokio::spawn(async move { FtsPreparedBatch::bind(vec![second]).await });
    tokio::task::yield_now().await;
    assert!(!waiting.is_finished());
    drop(first);
    waiting.await.unwrap().unwrap().unwrap().abort();
    assert!(queue.drain_operations(8).await.unwrap().is_empty());
}
#[tokio::test]
async fn recovery_refuses_invalid_keys_duplicate_batches_and_stale_high_water() {
    for (index_key, delete_batch, high_water) in [
        (vec![1], 2, 2),
        (1u64.to_be_bytes().to_vec(), 1, 2),
        (1u64.to_be_bytes().to_vec(), 2, 1),
    ] {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
        let index = PendingFtsIndex {
            batch_id: 1,
            collection: "docs".into(),
            doc_id: "index".into(),
            fields: fields("text"),
            seq: 0,
        };
        let delete = PendingFtsDelete {
            batch_id: delete_batch,
            collection: "docs".into(),
            doc_id: "delete".into(),
            seq: 0,
        };
        storage
            .put(
                Namespace::FtsIndexPending,
                &index_key,
                &zerompk::to_msgpack_vec(&index).unwrap(),
            )
            .await
            .unwrap();
        storage
            .put(
                Namespace::FtsDeletePending,
                &1u64.to_be_bytes(),
                &zerompk::to_msgpack_vec(&delete).unwrap(),
            )
            .await
            .unwrap();
        storage
            .put(
                Namespace::Meta,
                super::recovery::HIGH_WATER_KEY,
                &(high_water as u64).to_be_bytes(),
            )
            .await
            .unwrap();
        assert!(FtsOutbound::open(storage).await.is_err());
    }
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn split_namespace_scans_exclude_operations_admitted_after_the_initial_ceiling() {
    use super::injected::InterruptedStorage;
    use crate::nodedb::lock_ext::LockExt;

    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = Arc::new(FtsOutbound::open(Arc::clone(&storage)).await.unwrap());
    *storage.pause_scan_after.lock_or_recover() = Some(Namespace::FtsIndexPending);
    let draining = {
        let queue = Arc::clone(&queue);
        tokio::spawn(async move { queue.drain_operations(8).await })
    };
    storage.entered.notified().await;
    queue.stage_index("docs", "first", fields("first")).unwrap();
    queue.stage_delete("docs", "second").unwrap();
    queue.flush_staging().await.unwrap();
    storage.resume.notify_one();
    assert!(draining.await.unwrap().unwrap().is_empty());

    let operations = queue.drain_operations(8).await.unwrap();
    assert_eq!(operations.len(), 2);
    assert!(
        matches!(&operations[0], PendingFtsOperation::Index { entry, .. } if entry.doc_id == "first")
    );
    assert!(
        matches!(&operations[1], PendingFtsOperation::Delete { entry, .. } if entry.doc_id == "second")
    );
    assert!(operations[0].batch_id() < operations[1].batch_id());
}
