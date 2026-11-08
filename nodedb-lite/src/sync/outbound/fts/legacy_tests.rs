// SPDX-License-Identifier: Apache-2.0

//! Staging, durable transport, and interruption behavior.

use super::{
    FtsOutbound,
    injected::{InterruptedStorage, Interruption, PutRule},
};
use crate::{
    error::LiteError,
    nodedb::lock_ext::LockExt,
    storage::{engine::StorageEngine, pagedb_storage::PagedbStorageMem},
};
use nodedb_types::Namespace;
use std::sync::Arc;

fn fields(text: &str) -> Vec<(String, String)> {
    vec![("body".into(), text.into())]
}
async fn make_queue() -> FtsOutbound<PagedbStorageMem> {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    FtsOutbound::open(storage).await.unwrap()
}
fn staged_keys<S: StorageEngine>(queue: &FtsOutbound<S>) -> Vec<Vec<u8>> {
    queue
        .shared
        .state
        .lock_or_recover()
        .staged
        .iter()
        .map(|operation| operation.durable_key().to_vec())
        .collect()
}
fn interrupt(storage: &InterruptedStorage, namespace: Namespace, interruption: Interruption) {
    *storage.rule.lock_or_recover() = Some(PutRule {
        namespace,
        skip: 0,
        interruption,
    });
}

#[tokio::test]
async fn stage_and_flush_indexes() {
    let queue = make_queue().await;
    queue
        .stage_index("docs", "d1", fields("hello world"))
        .unwrap();
    queue
        .stage_index("docs", "d2", fields("rust rocks"))
        .unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    queue.flush_staging().await.unwrap();
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].1.doc_id, "d1");
    assert_eq!(rows[1].1.doc_id, "d2");
    assert_eq!(rows[0].1.fields, fields("hello world"));
}

#[tokio::test]
async fn stage_and_flush_deletes() {
    let queue = make_queue().await;
    queue.stage_delete("docs", "d1").unwrap();
    assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
    queue.flush_staging().await.unwrap();
    let rows = queue.drain_deletes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].1.doc_id, "d1");
}

#[tokio::test]
async fn durable_cap_returns_backpressure_before_staging_overflow() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = FtsOutbound::open_with_cap(storage, 2).await.unwrap();
    queue.stage_index("docs", "a", fields("foo")).unwrap();
    queue.stage_index("docs", "b", fields("bar")).unwrap();
    assert!(matches!(
        queue.stage_index("docs", "c", fields("baz")),
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(staged_keys(&queue).len(), 2);
    queue.flush_staging().await.unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 2);
    assert!(staged_keys(&queue).is_empty());
}

#[tokio::test]
async fn survives_reload() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.stage_index("docs", "v1", fields("text")).unwrap();
    queue.flush_staging().await.unwrap();
    drop(queue);
    let queue = FtsOutbound::open(storage).await.unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 1);
    queue.stage_index("docs", "v2", fields("text2")).unwrap();
    queue.flush_staging().await.unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 2);
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows[0].1.doc_id, "v1");
    assert_eq!(rows[1].1.doc_id, "v2");
}

#[tokio::test]
async fn storage_rejection_preserves_atomic_staged_prefix_and_tail() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    for id in ["prefix", "front", "tail"] {
        queue.stage_index("docs", id, fields(id)).unwrap();
    }
    let keys = staged_keys(&queue);
    *storage.rule.lock_or_recover() = Some(PutRule {
        namespace: Namespace::FtsIndexPending,
        skip: 1,
        interruption: Interruption::ErrorBefore,
    });
    assert!(matches!(
        queue.flush_staging().await,
        Err(LiteError::Storage { .. })
    ));
    assert_eq!(queue.pending_index_count().await.unwrap(), 0);
    assert_eq!(staged_keys(&queue), keys);
    assert_eq!(
        storage
            .inner
            .count(Namespace::FtsIndexPending)
            .await
            .unwrap(),
        0
    );
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(
        rows.iter().map(|(key, _)| key).collect::<Vec<_>>(),
        keys.iter().collect::<Vec<_>>()
    );
    assert_eq!(
        rows.iter()
            .map(|(_, entry)| entry.doc_id.as_str())
            .collect::<Vec<_>>(),
        vec!["prefix", "front", "tail"]
    );
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn cancellation_before_and_after_commit_preserves_front_key_and_tail() {
    for after in [false, true] {
        let storage = Arc::new(InterruptedStorage::new().await);
        let queue = Arc::new(FtsOutbound::open(Arc::clone(&storage)).await.unwrap());
        for id in ["front", "tail"] {
            queue.stage_index("docs", id, fields(id)).unwrap();
        }
        let keys = staged_keys(&queue);
        interrupt(
            &storage,
            Namespace::FtsIndexPending,
            if after {
                Interruption::PauseAfter
            } else {
                Interruption::PauseBefore
            },
        );
        let task = {
            let queue = Arc::clone(&queue);
            tokio::spawn(async move { queue.flush_staging().await })
        };
        storage.entered.notified().await;
        assert_eq!(staged_keys(&queue), keys);
        assert_eq!(queue.pending_index_count().await.unwrap(), 0);
        assert_eq!(
            storage
                .inner
                .count(Namespace::FtsIndexPending)
                .await
                .unwrap(),
            if after { 2 } else { 0 }
        );
        assert!(queue.drain_indexes(10).await.unwrap().is_empty());
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        queue.stage_index("docs", "new", fields("new")).unwrap();
        storage.resume.notify_one();
        queue.flush_staging().await.unwrap();
        let rows = queue.drain_indexes(10).await.unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].0, keys[0]);
        assert_eq!(rows[1].0, keys[1]);
        assert_eq!(
            rows.iter()
                .map(|(_, entry)| entry.doc_id.as_str())
                .collect::<Vec<_>>(),
            vec!["front", "tail", "new"]
        );
    }
}

#[tokio::test]
async fn proven_postcommit_error_preserves_nonzero_seq_at_capacity() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    queue.stage_index("docs", "front", fields("alpha")).unwrap();
    let key = staged_keys(&queue)[0].clone();
    interrupt(
        &storage,
        Namespace::FtsIndexPending,
        Interruption::ErrorAfter,
    );
    queue.flush_staging().await.unwrap();
    assert!(staged_keys(&queue).is_empty());
    let mut entry = queue.drain_indexes(10).await.unwrap()[0].1.clone();
    entry.seq = 77;
    let tracker = crate::sync::stream_seq::StreamSeqTracker::load(Arc::clone(&storage))
        .await
        .unwrap();
    tracker
        .record_ack(
            nodedb_types::sync::wire::stream_id_for(
                nodedb_types::sync::wire::EngineKind::Fts,
                "docs",
            ),
            77,
        )
        .await
        .unwrap();
    queue.update_index_entry(&key, &entry).await.unwrap();
    queue.flush_staging().await.unwrap();
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, key);
    assert_eq!(rows[0].1.seq, 77);
    let reopened = FtsOutbound::open(storage).await.unwrap();
    assert_eq!(reopened.drain_indexes(10).await.unwrap()[0].1.seq, 77);
}

#[tokio::test]
async fn index_backpressure_does_not_block_delete_spill_or_ack_retry() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let queue = FtsOutbound::open_with_cap(storage, 1).await.unwrap();
    queue.stage_index("docs", "first", fields("first")).unwrap();
    assert!(matches!(
        queue.stage_index("docs", "next", fields("next")),
        Err(LiteError::Backpressure { .. })
    ));
    queue.stage_delete("docs", "removed").unwrap();
    queue.flush_staging().await.unwrap();
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
    let rows = queue.drain_indexes(1).await.unwrap();
    assert_eq!(rows.len(), 1);
    queue.ack_index_keys(&[rows[0].0.clone()]).await.unwrap();
    queue.stage_index("docs", "next", fields("next")).unwrap();
    queue.flush_staging().await.unwrap();
    let rows = queue.drain_indexes(10).await.unwrap();
    assert_eq!(rows[0].1.doc_id, "next");
    assert!(staged_keys(&queue).is_empty());
}

#[tokio::test]
async fn proven_postcommit_delete_backpressure_releases_staged_barrier() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    queue.stage_index("docs", "first", fields("first")).unwrap();
    assert!(matches!(
        queue.stage_index("docs", "blocked", fields("blocked")),
        Err(LiteError::Backpressure { .. })
    ));
    queue.stage_delete("docs", "removed").unwrap();
    let key = staged_keys(&queue)[1].clone();
    interrupt(
        &storage,
        Namespace::FtsDeletePending,
        Interruption::BackpressureAfter,
    );
    queue.flush_staging().await.unwrap();
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
    assert!(staged_keys(&queue).is_empty());
    let rows = queue.drain_deletes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, key);
    assert_eq!(rows[0].1.doc_id, "removed");
}

#[tokio::test]
async fn storage_errors_survive_other_kind_capacity_rejection_and_drain() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), 1)
        .await
        .unwrap();
    queue.stage_index("docs", "first", fields("first")).unwrap();
    assert!(matches!(
        queue.stage_index("docs", "blocked", fields("blocked")),
        Err(LiteError::Backpressure { .. })
    ));
    queue.stage_delete("docs", "removed").unwrap();
    interrupt(
        &storage,
        Namespace::FtsDeletePending,
        Interruption::ErrorBefore,
    );
    assert!(matches!(
        queue.drain_indexes(10).await,
        Err(LiteError::Storage { .. })
    ));
    assert_eq!(staged_keys(&queue).len(), 2);
    queue.flush_staging().await.unwrap();
    *storage.scan_error.lock_or_recover() = Some(Namespace::FtsIndexPending);
    assert!(matches!(
        queue.drain_indexes(10).await,
        Err(LiteError::Storage { .. })
    ));
    *storage.scan_error.lock_or_recover() = Some(Namespace::FtsDeletePending);
    assert!(matches!(
        queue.drain_deletes(10).await,
        Err(LiteError::Storage { .. })
    ));
}

#[tokio::test]
async fn ack_index_keys_removes_entries() {
    let queue = make_queue().await;
    queue.stage_index("docs", "d1", fields("text")).unwrap();
    queue.stage_index("docs", "d2", fields("text2")).unwrap();
    queue.flush_staging().await.unwrap();
    let rows = queue.drain_indexes(1).await.unwrap();
    assert_eq!(rows.len(), 1);
    queue.ack_index_keys(&[rows[0].0.clone()]).await.unwrap();
    assert_eq!(queue.pending_index_count().await.unwrap(), 1);
    assert_eq!(queue.drain_indexes(10).await.unwrap()[0].1.doc_id, "d2");
}

#[tokio::test]
async fn ack_delete_keys_removes_entries() {
    let queue = make_queue().await;
    queue.stage_delete("docs", "d1").unwrap();
    queue.stage_delete("docs", "d2").unwrap();
    queue.flush_staging().await.unwrap();
    let rows = queue.drain_deletes(1).await.unwrap();
    assert_eq!(rows.len(), 1);
    queue.ack_delete_keys(&[rows[0].0.clone()]).await.unwrap();
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
    assert_eq!(queue.drain_deletes(10).await.unwrap()[0].1.doc_id, "d2");
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn concurrent_staging_enforces_memory_capacity() {
    let queue = Arc::new(make_queue().await);
    std::thread::scope(|scope| {
        let workers = (0..8)
            .map(|worker| {
                let queue = Arc::clone(&queue);
                scope.spawn(move || {
                    (0..1024)
                        .filter(|entry| {
                            queue
                                .stage_delete("docs", &format!("{worker}-{entry}"))
                                .is_ok()
                        })
                        .count()
                })
            })
            .collect::<Vec<_>>();
        let admitted: usize = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .sum();
        assert_eq!(admitted, super::staging::STAGING_CAP);
    });
    assert_eq!(staged_keys(&queue).len(), super::staging::STAGING_CAP);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn spill_panic_fences_admission_and_reopen_recovers_only_atomic_commits() {
    for after in [false, true] {
        let storage = Arc::new(InterruptedStorage::new().await);
        let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
        queue.stage_index("docs", "one", fields("one")).unwrap();
        queue.stage_delete("docs", "two").unwrap();
        interrupt(
            &storage,
            Namespace::FtsIndexPending,
            if after {
                Interruption::PanicAfter
            } else {
                Interruption::PanicBefore
            },
        );
        assert!(matches!(
            queue.flush_staging().await,
            Err(LiteError::JoinError { .. })
        ));
        assert!(matches!(
            queue.stage_delete("docs", "fenced"),
            Err(LiteError::Storage { .. })
        ));
        assert!(matches!(
            queue.drain_operations(10).await,
            Err(LiteError::Storage { .. })
        ));
        drop(queue);
        let reopened = FtsOutbound::open(storage).await.unwrap();
        assert_eq!(
            reopened.drain_operations(10).await.unwrap().len(),
            if after { 2 } else { 0 }
        );
    }
}

#[tokio::test]
async fn unreadable_postcommit_outcome_keeps_barrier_and_fences_queue() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.stage_delete("docs", "removed").unwrap();
    let keys = staged_keys(&queue);
    interrupt(
        &storage,
        Namespace::FtsDeletePending,
        Interruption::BackpressureAfter,
    );
    *storage.get_backpressure.lock_or_recover() = Some(Namespace::FtsDeletePending);
    assert!(matches!(
        queue.flush_staging().await,
        Err(LiteError::Storage { .. })
    ));
    assert_eq!(staged_keys(&queue), keys);
    assert!(matches!(
        queue.drain_deletes(10).await,
        Err(LiteError::Storage { .. })
    ));
    assert!(matches!(
        queue.stage_delete("docs", "fenced"),
        Err(LiteError::Storage { .. })
    ));
    drop(queue);
    let reopened = FtsOutbound::open(storage).await.unwrap();
    let rows = reopened.drain_deletes(10).await.unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, keys[0]);
}

#[tokio::test]
async fn capacity_and_publication_use_cached_counts_without_payload_scans() {
    use std::sync::atomic::Ordering;
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = FtsOutbound::open_with_cap(Arc::clone(&storage), 2)
        .await
        .unwrap();
    storage.payload_scans.store(0, Ordering::SeqCst);
    storage.key_scans.store(0, Ordering::SeqCst);
    queue
        .stage_index("docs", "staged", fields("staged"))
        .unwrap();
    let contribution = queue
        .prepare_document_entries("docs", &[("private".into(), fields("private"))])
        .await
        .unwrap();
    assert!(matches!(
        queue.stage_index("docs", "excluded", fields("excluded")),
        Err(LiteError::Backpressure { .. })
    ));
    let mut batch = super::FtsPreparedBatch::bind(vec![contribution])
        .await
        .unwrap()
        .unwrap();
    let writes = batch.take_writes();
    batch.before_io();
    storage.batch_write(&writes).await.unwrap();
    batch.publish();
    assert_eq!(queue.pending_index_count().await.unwrap(), 2);
    assert!(matches!(
        queue.stage_index("docs", "excluded", fields("excluded")),
        Err(LiteError::Backpressure { .. })
    ));
    assert_eq!(storage.payload_scans.load(Ordering::SeqCst), 0);
    assert_eq!(storage.key_scans.load(Ordering::SeqCst), 0);
}
