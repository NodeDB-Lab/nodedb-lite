use std::collections::HashMap;

use nodedb_query::msgpack_scan::KvBodyShape;

use super::*;
use crate::config::LiteConfig;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::query::engine::test_engine;
use crate::query::kv_ops::body::encode_kv_body;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::with_snapshot_scope;

#[tokio::test]
async fn a_materialize_scan_with_only_key_reads_that_key_alone() {
    let engine = test_engine().await;
    for (key, value) in [("a", "1"), ("b", "2"), ("c", "3")] {
        let stored = encode_value(0, value.as_bytes());
        engine
            .storage
            .put(Namespace::Kv, &kv_key("kv", key.as_bytes()), &stored)
            .await
            .expect("put");
    }
    let payload = |result: QueryResult| match result.rows.first().and_then(|r| r.first()) {
        Some(Value::Bytes(bytes)) => bytes.clone(),
        other => panic!("no payload: {other:?}"),
    };
    let one = kv_materialize_scan(&engine, "kv", b"", 10, Some(&b"b"[..]), None)
        .await
        .expect("only key");
    let expected = encode_materialize_payload(&[], &[(b"b".to_vec(), b"2".to_vec())]);
    assert_eq!(payload(one), expected);
    let absent = kv_materialize_scan(&engine, "kv", b"", 10, Some(&b"z"[..]), None)
        .await
        .expect("absent key");
    assert_eq!(payload(absent), encode_materialize_payload(&[], &[]));
}

#[tokio::test]
async fn scoped_sql_kv_reads_use_frozen_overlay_for_all_read_ops() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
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
    db.query_engine
        .execute_sql("CREATE COLLECTION col (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    db.kv_put("col", "a", b"stored_a").await.unwrap();
    db.kv_put("col", "b", b"stored_b").await.unwrap();
    db.kv_put("col", "c", b"stored_c").await.unwrap();
    db.kv_flush().await.unwrap();

    db.kv_put("col", "a", b"buf_a").await.unwrap();
    db.kv_delete("col", "b").await.unwrap();
    db.kv_put("col", "d", b"buf_d").await.unwrap();
    db.kv_put_with_ttl("col", "e", b"buf_e", 60_000)
        .await
        .unwrap();
    let typed = encode_kv_body(
        HashMap::from([("n".to_string(), Value::Integer(42))]),
        KvBodyShape::Map,
    )
    .unwrap();
    db.kv_put("typed", "t1", &typed).await.unwrap();

    let ops_before = db.kv_local.write_buf.lock_or_recover().ops.len();
    let pin = SharedPin::new(
        db.storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .unwrap(),
    );

    // Post-capture write + flush must remain invisible to `pin`.
    db.kv_put("col", "a", b"after_a").await.unwrap();
    db.kv_put("col", "z", b"after_z").await.unwrap();
    db.kv_flush().await.unwrap();

    with_snapshot_scope(pin, async {
        let got = kv_get(&db.query_engine, "col", b"a", None).await.unwrap();
        assert_eq!(
            got.rows,
            vec![vec![
                Value::Bytes(b"a".to_vec()),
                Value::Bytes(b"buf_a".to_vec()),
            ]]
        );
        let deleted = kv_get(&db.query_engine, "col", b"b", None).await.unwrap();
        assert!(deleted.rows.is_empty());

        let ttl = kv_get_ttl(&db.query_engine, "col", b"e").await.unwrap();
        assert!(matches!(ttl.rows[0][0], Value::Integer(ms) if ms > 0));

        let keys = [b"a".to_vec(), b"b".to_vec(), b"d".to_vec(), b"z".to_vec()];
        let batch = kv_batch_get(&db.query_engine, "col", &keys).await.unwrap();
        assert_eq!(
            batch.rows,
            vec![
                vec![Value::Bytes(b"a".to_vec()), Value::Bytes(b"buf_a".to_vec())],
                vec![Value::Bytes(b"b".to_vec()), Value::Null],
                vec![Value::Bytes(b"d".to_vec()), Value::Bytes(b"buf_d".to_vec())],
                vec![Value::Bytes(b"z".to_vec()), Value::Null],
            ]
        );

        let field = kv_field_get(&db.query_engine, "typed", b"t1", &["n".into()])
            .await
            .unwrap();
        assert_eq!(field.rows, vec![vec![Value::Integer(42)]]);

        let scanned = kv_scan(&db.query_engine, "col", b"b", 2, None, None)
            .await
            .unwrap();
        assert_eq!(
            scanned.rows,
            vec![
                vec![
                    Value::Bytes(b"c".to_vec()),
                    Value::Bytes(b"stored_c".to_vec()),
                ],
                vec![Value::Bytes(b"d".to_vec()), Value::Bytes(b"buf_d".to_vec())],
            ]
        );

        let sql_one = db
            .query_engine
            .execute_sql("SELECT value FROM col WHERE key = 'a'")
            .await
            .unwrap();
        assert_eq!(sql_one.rows, vec![vec![Value::String("buf_a".into())]]);
        let sql_del = db
            .query_engine
            .execute_sql("SELECT value FROM col WHERE key = 'b'")
            .await
            .unwrap();
        assert!(sql_del.rows.is_empty());
    })
    .await;

    assert_eq!(ops_before, 5);
    db.shutdown().await;
}
