use super::*;
use crate::{LiteConfig, PagedbStorageMem};
use nodedb_types::Namespace;
use std::sync::atomic::Ordering;

#[tokio::test]
async fn shutdown_persists_healthy_buffered_kv_before_source_closure() {
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("cfg", "key", b"value").await.unwrap();
    assert!(
        db.storage
            .get(Namespace::Kv, b"cfg\0key")
            .await
            .unwrap()
            .is_none()
    );
    db.shutdown().await;
    let stored = db
        .storage
        .get(Namespace::Kv, b"cfg\0key")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(&stored[8..], b"value");
    assert!(db.kv_put("cfg", "late", b"late").await.is_err());
    db.shutdown().await;
}

#[tokio::test]
async fn shutdown_skips_new_buffer_flush_when_source_receipt_is_unknown() {
    let storage = crate::sync::outbound::vector::test_storage::InterruptedStorage::new().await;
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("cfg", "key", b"value").await.unwrap();
    db.fts_state
        .commits
        .fence("source receipt remains unreadable: reopen the database".into());
    db.storage.mode.store(1, Ordering::SeqCst);
    db.shutdown().await;
    assert_eq!(db.storage.mode.load(Ordering::SeqCst), 1);
    assert!(
        db.storage
            .get(Namespace::Kv, b"cfg\0key")
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn reopen_right_after_shutdown_succeeds_across_cycles() {
    use crate::{Encryption, PagedbStorageDefault};
    use nodedb_client::NodeDb;
    use nodedb_types::value::Value;

    let dir = tempfile::tempdir().unwrap();
    for i in 0..25 {
        let path = dir.path().join(format!("c{i}"));
        {
            let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
                .await
                .unwrap();
            let db = NodeDbLite::open_with_config(
                storage,
                LiteConfig {
                    sync_enabled: false,
                    auto_compact_ms: 0,
                    ..LiteConfig::default()
                },
            )
            .await
            .unwrap();
            db.execute_sql(
                "CREATE COLLECTION ledger (request_id BIGINT NOT NULL PRIMARY KEY, state BIGINT NOT NULL) WITH (engine = 'document_strict')",
                &[],
            )
            .await
            .unwrap();
            for id in 1..=20i64 {
                db.strict_insert("ledger", &[Value::Integer(id), Value::Integer(1)])
                    .await
                    .unwrap();
            }
            db.shutdown().await;
        }
        let reopened = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("immediate reopen after shutdown must not fail with AlreadyOpen");
        let db = NodeDbLite::open_with_config(
            reopened,
            LiteConfig {
                sync_enabled: false,
                auto_compact_ms: 0,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.shutdown().await;
    }
}
