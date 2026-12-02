// SPDX-License-Identifier: Apache-2.0
//! KV source outcomes preserve source rows and outbound rows together.

use super::super::reads::{decode_value, kv_key};
use super::super::{sync_capture::record_kv_write, writes};
use crate::storage::engine::StorageEngine;
use crate::sync::outbound::durable_queue::test_storage::{InterruptedStorage, Interruption};
use crate::sync::{PendingKvOp, PendingKvWrite};
use crate::{LiteConfig, NodeDbLite};
use nodedb_client::NodeDb;
use nodedb_physical::physical_plan::KvCounterShape;
use nodedb_types::{Namespace, Value};
use std::{sync::Arc, time::Duration};

type Database = NodeDbLite<InterruptedStorage>;

async fn open(cap: usize) -> Arc<Database> {
    NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            outbound_queue_cap: cap,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap()
}
async fn queued(db: &Database) -> Vec<PendingKvWrite> {
    db.kv_outbound
        .as_ref()
        .unwrap()
        .drain(usize::MAX)
        .await
        .unwrap()
        .into_iter()
        .map(|(_, write)| write)
        .collect()
}
fn value(write: &PendingKvWrite, column: &str) -> Option<Value> {
    match &write.op {
        PendingKvOp::Put { row, .. } => nodedb_types::value_from_msgpack(row)
            .unwrap()
            .get(column)
            .cloned(),
        PendingKvOp::Delete => None,
    }
}
async fn create(db: &Database) {
    db.execute_sql(
        "CREATE COLLECTION items (key TEXT PRIMARY KEY, n INT, label TEXT) WITH (engine='kv')",
        &[],
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn public_source_and_outbound_resolve_absent_and_committed_responses() {
    let db = open(16).await;
    db.storage.interrupt(Interruption::Absent);
    assert!(db.kv_put("cfg", "k", b"before").await.is_err());
    assert_eq!(db.kv_get("cfg", "k").await.unwrap(), None);
    assert!(queued(&db).await.is_empty());
    assert!(db.kv_local.write_buf.lock().unwrap().ops.is_empty());

    db.storage.interrupt(Interruption::Committed);
    db.kv_put("cfg", "k", b"after").await.unwrap();
    assert_eq!(
        db.kv_get("cfg", "k").await.unwrap(),
        Some(b"after".to_vec())
    );
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(
        value(&pending[0], "value"),
        Some(Value::String("after".into()))
    );
    let stored = db
        .storage
        .get(Namespace::Kv, &kv_key("cfg", b"k"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_value(&stored).unwrap(), (0, b"after".as_slice()));
    db.shutdown().await;
}

#[tokio::test]
async fn sql_source_and_outbound_resolve_absent_and_committed_responses() {
    let db = open(16).await;
    create(&db).await;
    db.storage.interrupt(Interruption::Absent);
    assert!(
        db.execute_sql(
            "INSERT INTO items (key, n, label) VALUES ('a', 1, 'before')",
            &[]
        )
        .await
        .is_err()
    );
    assert!(
        db.storage
            .get(Namespace::Kv, &kv_key("items", b"a"))
            .await
            .unwrap()
            .is_none()
    );
    assert!(queued(&db).await.is_empty());
    db.storage.interrupt(Interruption::Committed);
    db.execute_sql(
        "INSERT INTO items (key, n, label) VALUES ('a', 2, 'after')",
        &[],
    )
    .await
    .unwrap();
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(value(&pending[0], "n"), Some(Value::Integer(2)));
    assert_eq!(
        value(&pending[0], "label"),
        Some(Value::String("after".into()))
    );
    assert_eq!(
        db.execute_sql("SELECT n FROM items WHERE key = 'a'", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Integer(2)]]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn unknown_source_receipt_fences_public_sql_and_outbound_until_close() {
    let db = open(16).await;
    create(&db).await;
    db.storage.interrupt(Interruption::Unknown);
    assert!(db.kv_put("cfg", "k", b"uncertain").await.is_err());
    assert!(db.kv_get("cfg", "k").await.is_err());
    assert!(db.kv_put("cfg", "next", b"refused").await.is_err());
    assert!(db.execute_sql("SELECT * FROM items", &[]).await.is_err());
    assert!(db.kv_outbound.as_ref().unwrap().drain(16).await.is_err());
    tokio::time::timeout(Duration::from_secs(2), db.shutdown())
        .await
        .unwrap();
}

#[tokio::test]
async fn cancelled_public_source_keeps_order_and_shutdown_drains_owned_commit() {
    let db = open(16).await;
    db.storage.interrupt(Interruption::Pause);
    let writer = Arc::clone(&db);
    let task = tokio::spawn(async move { writer.kv_put("cfg", "k", b"durable").await });
    db.storage.entered.notified().await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    assert!(
        Arc::clone(&db.kv_local.write_order)
            .try_lock_owned()
            .is_err()
    );
    let shutdown = Arc::clone(&db);
    let mut stop = tokio::spawn(async move { shutdown.shutdown().await });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut stop)
            .await
            .is_err()
    );
    db.storage.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(2), stop)
        .await
        .unwrap()
        .unwrap();
    let stored = db
        .storage
        .inner
        .get(Namespace::Kv, &kv_key("cfg", b"k"))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(decode_value(&stored).unwrap().1, b"durable");
    assert_eq!(
        db.storage
            .inner
            .count(Namespace::KvPushPending)
            .await
            .unwrap(),
        1
    );
}

#[tokio::test]
async fn cap_refusal_preserves_existing_source_and_outbound() {
    let db = open(1).await;
    db.kv_put("cfg", "k", b"first").await.unwrap();
    assert!(db.kv_put("cfg", "k", b"second").await.is_err());
    assert_eq!(
        db.kv_get("cfg", "k").await.unwrap(),
        Some(b"first".to_vec())
    );
    assert_eq!(queued(&db).await.len(), 1);
    db.shutdown().await;
}

#[tokio::test]
async fn cas_noop_preserves_queue_and_counter_queues_actual_postimage_with_expiry() {
    let db = open(16).await;
    db.kv_put_with_ttl("ctr", "n", b"4", 60_000).await.unwrap();
    let expiry = match queued(&db).await[0].op {
        PendingKvOp::Put { expire_at_ms, .. } => expire_at_ms,
        _ => panic!("put"),
    };
    let result = record_kv_write(
        &db.query_engine,
        vec![("ctr".into(), b"n".to_vec())],
        writes::kv_cas(&db.query_engine, "ctr", b"n", b"wrong", b"10"),
    )
    .await
    .unwrap();
    assert_eq!(result.rows_affected, 0);
    assert_eq!(queued(&db).await.len(), 1);
    record_kv_write(
        &db.query_engine,
        vec![("ctr".into(), b"n".to_vec())],
        writes::kv_incr(&db.query_engine, "ctr", b"n", 3, 0, &KvCounterShape::Raw),
    )
    .await
    .unwrap();
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 2);
    assert_eq!(value(&pending[1], "value"), Some(Value::String("7".into())));
    assert!(
        matches!(pending[1].op, PendingKvOp::Put { expire_at_ms, .. } if expire_at_ms == expiry)
    );
    db.shutdown().await;
}

#[tokio::test]
async fn unique_index_refusal_preserves_source_and_outbound() {
    let db = open(16).await;
    create(&db).await;
    db.execute_sql("CREATE UNIQUE INDEX by_label ON items (label)", &[])
        .await
        .unwrap();
    db.execute_sql(
        "INSERT INTO items (key, n, label) VALUES ('a', 1, 'one')",
        &[],
    )
    .await
    .unwrap();
    let before = queued(&db).await.len();
    assert!(
        db.execute_sql(
            "INSERT INTO items (key, n, label) VALUES ('b', 2, 'one')",
            &[]
        )
        .await
        .is_err()
    );
    assert_eq!(queued(&db).await.len(), before);
    assert!(
        db.storage
            .get(Namespace::Kv, &kv_key("items", b"b"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(
        db.execute_sql("SELECT key FROM items WHERE label = 'one'", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::String("a".into())]]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn repeated_batch_keys_queue_only_the_final_durable_row() {
    let db = open(16).await;
    let entries = vec![
        (b"k".to_vec(), b"before".to_vec()),
        (b"k".to_vec(), b"after".to_vec()),
    ];
    record_kv_write(
        &db.query_engine,
        Vec::new(),
        writes::kv_batch_put(&db.query_engine, "cfg", &entries, 0),
    )
    .await
    .unwrap();
    assert_eq!(
        db.kv_get("cfg", "k").await.unwrap(),
        Some(b"after".to_vec())
    );
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(
        value(&pending[0], "value"),
        Some(Value::String("after".into()))
    );
    db.shutdown().await;
}

#[tokio::test]
async fn same_key_writes_keep_source_order_and_outbound_order_after_cancellation() {
    let db = open(16).await;
    db.storage.interrupt(Interruption::Pause);
    let first = Arc::clone(&db);
    let first = tokio::spawn(async move { first.kv_put("cfg", "k", b"first").await });
    db.storage.entered.notified().await;
    first.abort();
    let next = Arc::clone(&db);
    let mut next = tokio::spawn(async move { next.kv_put("cfg", "k", b"second").await });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut next)
            .await
            .is_err()
    );
    db.storage.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(2), next)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        db.kv_get("cfg", "k").await.unwrap(),
        Some(b"second".to_vec())
    );
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 2);
    assert_eq!(
        value(&pending[0], "value"),
        Some(Value::String("first".into()))
    );
    assert_eq!(
        value(&pending[1], "value"),
        Some(Value::String("second".into()))
    );
    assert!(pending[0].batch_id < pending[1].batch_id);
    db.shutdown().await;
}

#[tokio::test]
async fn cancelled_sql_source_finishes_its_exact_row_and_queue() {
    let db = open(16).await;
    create(&db).await;
    db.storage.interrupt(Interruption::Pause);
    let writer = Arc::clone(&db);
    let writer = tokio::spawn(async move {
        writer
            .execute_sql(
                "INSERT INTO items (key, n, label) VALUES ('a', 3, 'three')",
                &[],
            )
            .await
    });
    db.storage.entered.notified().await;
    writer.abort();
    db.storage.resume.notify_one();
    let order = tokio::time::timeout(
        Duration::from_secs(2),
        Arc::clone(&db.kv_local.write_order).lock_owned(),
    )
    .await
    .unwrap();
    drop(order);
    assert_eq!(
        db.execute_sql("SELECT n FROM items WHERE key = 'a'", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Integer(3)]]
    );
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(value(&pending[0], "n"), Some(Value::Integer(3)));
    db.shutdown().await;
}

#[tokio::test]
async fn source_rows_and_expiry_reopen_with_matching_outbound_without_flush() {
    let directory = tempfile::tempdir().unwrap();
    let storage = crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
        .await
        .unwrap();
    let config = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: true,
        ..LiteConfig::default()
    };
    let db = NodeDbLite::open_with_config(storage, config.clone())
        .await
        .unwrap();
    db.kv_put_with_ttl("cfg", "raw", &[0xff, 0xfe], 60_000)
        .await
        .unwrap();
    db.execute_sql(
        "CREATE COLLECTION items (key TEXT PRIMARY KEY, n INT) WITH (engine='kv')",
        &[],
    )
    .await
    .unwrap();
    db.execute_sql("INSERT INTO items (key, n) VALUES ('typed', 8)", &[])
        .await
        .unwrap();
    let before = db.kv_outbound.as_ref().unwrap().drain(16).await.unwrap();
    db.shutdown().await;
    drop(db);
    let storage = crate::PagedbStorageDefault::open(directory.path(), crate::Encryption::Plaintext)
        .await
        .unwrap();
    let db = NodeDbLite::open_with_config(storage, config).await.unwrap();
    assert_eq!(
        db.kv_get("cfg", "raw").await.unwrap(),
        Some(vec![0xff, 0xfe])
    );
    assert_eq!(
        db.execute_sql("SELECT n FROM items WHERE key = 'typed'", &[])
            .await
            .unwrap()
            .rows,
        vec![vec![Value::Integer(8)]]
    );
    let restored = db.kv_outbound.as_ref().unwrap().drain(16).await.unwrap();
    assert_eq!(restored, before);
    db.shutdown().await;
}

#[tokio::test]
async fn refused_buffer_flush_preserves_overlay_and_later_sql_follows_buffer_order() {
    let db = open(16).await;
    let key = kv_key("cfg", b"k");
    let encoded = super::super::reads::encode_value(0, b"buffered");
    {
        let mut buffer = db.kv_local.write_buf.lock().unwrap();
        buffer.ops.push(crate::storage::engine::WriteOp::Put {
            ns: Namespace::Kv,
            key: key.clone(),
            value: encoded.clone(),
        });
        Arc::make_mut(&mut buffer.overlay).insert(key.clone(), Some(encoded));
    }
    db.storage.interrupt(Interruption::Absent);
    assert!(db.kv_flush().await.is_err());
    assert_eq!(
        db.kv_get("cfg", "k").await.unwrap(),
        Some(b"buffered".to_vec())
    );
    assert!(db.storage.get(Namespace::Kv, &key).await.unwrap().is_none());
    assert!(queued(&db).await.is_empty());
    writes::kv_put(&db.query_engine, "cfg", b"k", b"sql", 0)
        .await
        .unwrap();
    assert!(db.kv_local.write_buf.lock().unwrap().ops.is_empty());
    assert_eq!(db.kv_get("cfg", "k").await.unwrap(), Some(b"sql".to_vec()));
    let pending = queued(&db).await;
    assert_eq!(pending.len(), 1);
    assert_eq!(
        value(&pending[0], "value"),
        Some(Value::String("sql".into()))
    );
    db.shutdown().await;
}

#[tokio::test]
async fn shutdown_releases_buffer_flush_waiting_behind_ddl_when_source_becomes_unknown() {
    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("cfg", "buffered", b"value").await.unwrap();
    let registry = Arc::clone(&db.fts_state.commits);
    let retained = Arc::clone(&db.query_engine.indexes.durable_ddl)
        .read_owned()
        .await;
    let registration = registry.register().unwrap();
    let fence = Arc::new(tokio::sync::Notify::new());
    let notify = Arc::clone(&fence);
    let unresolved = tokio::spawn(async move {
        notify.notified().await;
        registry.fence("source outcome remains unknown: close and reopen".into());
        registry.closed().await;
        drop(retained);
        drop(registration);
    });
    let mut ddl_writer = Box::pin(Arc::clone(&db.query_engine.indexes.durable_ddl).write_owned());
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut ddl_writer)
            .await
            .is_err()
    );
    let shutdown = Arc::clone(&db);
    let mut shutdown = tokio::spawn(async move { shutdown.shutdown().await });
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if Arc::clone(&db.kv_local.source_gate)
                .try_read_owned()
                .is_err()
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut shutdown)
            .await
            .is_err()
    );
    fence.notify_one();
    tokio::time::timeout(Duration::from_secs(2), shutdown)
        .await
        .unwrap()
        .unwrap();
    unresolved.await.unwrap();
    assert!(
        db.storage
            .inner
            .get(Namespace::Kv, &kv_key("cfg", b"buffered"))
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(db.kv_local.write_buf.lock().unwrap().ops.len(), 1);
}

/// A purge waits for the KV write-order lock. A close while it waits
/// refuses the purge, and every buffered row stays.
#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn queued_collection_purge_rejects_closed_admission_before_forgetting_buffered_rows() {
    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    db.kv_put("cfg", "buffered", b"value").await.unwrap();
    let order = Arc::clone(&db.kv_local.write_order).lock_owned().await;
    let drop_db = Arc::clone(&db);
    let mut drop_task =
        tokio::spawn(async move { drop_db.query_engine.purge_collection_local("cfg").await });
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut drop_task)
            .await
            .is_err()
    );
    db.fts_state.commits.signal_close();
    assert!(
        tokio::time::timeout(Duration::from_secs(2), drop_task)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    drop(order);
    assert_eq!(db.kv_local.write_buf.lock().unwrap().ops.len(), 1);
    assert_eq!(
        db.kv_get("cfg", "buffered").await.unwrap(),
        Some(b"value".to_vec())
    );
    db.shutdown().await;
}
