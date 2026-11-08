use super::test_support::RecordingSink;
use super::*;

use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::sync::{SyncConfig, outbound::vector::test_storage::InterruptedStorage};
use crate::{LiteConfig, NodeDbLite};
use nodedb_types::Namespace;

#[tokio::test]
async fn cancelled_ack_caller_preserves_one_cached_retirement() {
    for mode in [3, 4] {
        let db = NodeDbLite::open_with_config(
            InterruptedStorage::new().await,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: true,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        let queue = db.fts_outbound.as_ref().unwrap();
        queue
            .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
            .unwrap();
        let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
        let delegate: Arc<dyn SyncDelegate> = db.clone();
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        assert!(push(&client, &delegate, &sink).await.is_continue());
        db.storage.reset_reads();
        db.storage.mode.store(mode, Ordering::SeqCst);
        let receive = {
            let delegate = Arc::clone(&delegate);
            tokio::spawn(async move {
                delegate
                    .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
                    .await
            })
        };
        tokio::time::timeout(Duration::from_secs(5), db.storage.entered.notified())
            .await
            .unwrap();
        receive.abort();
        assert!(receive.await.unwrap_err().is_cancelled());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), queue.pending_index_count())
                .await
                .is_err()
        );
        db.storage.release.notify_one();
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), queue.pending_index_count())
                .await
                .unwrap()
                .unwrap(),
            0
        );
        delegate
            .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
            .await
            .unwrap();
        queue.clear_in_flight().await;
        assert_eq!(queue.pending_index_count().await.unwrap(), 0);
        queue
            .stage_index("docs", "next", vec![("body".into(), "alpha".into())])
            .unwrap();
        queue.flush_staging().await.unwrap();
        assert_eq!(queue.pending_index_count().await.unwrap(), 1);
        db.shutdown().await;
    }
}

#[tokio::test]
async fn shutdown_joins_cancelled_ack_while_pending_lookup_is_blocked() {
    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("docs", "one", vec![("body".into(), "alpha".into())])
        .unwrap();
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    db.storage.pause_pending_get.store(true, Ordering::SeqCst);
    let ack_delegate = delegate.clone();
    let receive = tokio::spawn(async move {
        ack_delegate
            .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
            .await
    });
    tokio::time::timeout(Duration::from_secs(5), db.storage.entered.notified())
        .await
        .unwrap();
    receive.abort();
    let _ = receive.await;
    let closing = db.clone();
    let shutdown = tokio::spawn(async move { closing.shutdown().await });
    tokio::time::timeout(Duration::from_secs(5), async {
        while queue.admit_ack().await.is_ok() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(!shutdown.is_finished());
    db.storage.release.notify_one();
    tokio::time::timeout(Duration::from_secs(5), shutdown)
        .await
        .unwrap()
        .unwrap();
    // Shutdown seals the tracker before the admitted lookup resumes. No retirement
    // starts after closure, and the unconfirmed durable operation remains.
    assert!(queue.pending_index_count().await.is_err());
    assert!(
        crate::storage::engine::StorageEngine::get(
            db.storage.as_ref(),
            Namespace::FtsIndexPending,
            &1_u64.to_be_bytes()
        )
        .await
        .unwrap()
        .is_some()
    );
    assert!(
        delegate
            .acknowledge_fts_operation(Namespace::FtsIndexPending, 1, "docs", 1)
            .await
            .is_err()
    );
}
