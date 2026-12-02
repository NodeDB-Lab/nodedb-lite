// SPDX-License-Identifier: Apache-2.0

use super::tests::{open_unflushed_db, snapshot_pin};
use super::*;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::storage::snapshot_scope::with_snapshot_scope;

async fn assert_gets(db: &NodeDbLite<PagedbStorageMem>, expected: &[(&str, Option<&[u8]>)]) {
    for &(key, want) in expected {
        assert_eq!(
            db.kv_get("col", key).await.unwrap().as_deref(),
            want,
            "{key}"
        );
    }
}

fn pairs(items: &[(&str, &str)]) -> Vec<(Vec<u8>, Vec<u8>)> {
    items
        .iter()
        .map(|(k, v)| (k.as_bytes().to_vec(), v.as_bytes().to_vec()))
        .collect()
}

#[tokio::test]
async fn buffered_writes_are_visible_to_scoped_kv_and_sql_reads_without_flushing() {
    use nodedb_types::value::Value;

    let db = open_unflushed_db().await;
    db.query_engine
        .execute_sql("CREATE COLLECTION col (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')")
        .await
        .unwrap();
    for (k, v) in [
        ("a", b"stored_a".as_slice()),
        ("b", b"stored_b"),
        ("c", b"stored_c"),
    ] {
        db.kv_put("col", k, v).await.unwrap();
    }
    db.kv_flush().await.unwrap();

    db.kv_put("col", "a", b"buf_a").await.unwrap();
    db.kv_delete("col", "b").await.unwrap();
    db.kv_put("col", "d", b"buf_d").await.unwrap();
    db.kv_put_with_ttl("col", "e", b"buf_e", 60_000)
        .await
        .unwrap();
    db.kv_put("other", "x", b"other_x").await.unwrap();
    let ops_before = db.kv_local.write_buf.lock_or_recover().ops.len();
    assert!(
        db.storage
            .get(Namespace::Kv, &kv_key("col", b"d"))
            .await
            .unwrap()
            .is_none()
    );

    let pin = snapshot_pin(&db).await;
    with_snapshot_scope(pin, async {
        let gets = [
            ("a", Some(b"buf_a".as_slice())),
            ("b", None),
            ("c", Some(b"stored_c")),
            ("d", Some(b"buf_d")),
        ];
        assert_gets(&db, &gets).await;
        assert_eq!(
            db.kv_live_entry("col", "a").await.unwrap().0,
            Some(b"buf_a".to_vec())
        );
        assert_eq!(db.kv_live_entry("col", "b").await.unwrap().0, None);
        assert_eq!(
            db.kv_range_scan("col", None, None, None).await.unwrap(),
            pairs(&[
                ("a", "buf_a"),
                ("c", "stored_c"),
                ("d", "buf_d"),
                ("e", "buf_e")
            ])
        );
        assert_eq!(
            db.kv_range_scan("col", Some(b"b"), Some(b"e"), Some(2))
                .await
                .unwrap(),
            pairs(&[("c", "stored_c"), ("d", "buf_d")])
        );
        assert_eq!(
            db.kv_scan("col", "b", 2).await.unwrap(),
            vec![
                ("c".into(), b"stored_c".to_vec()),
                ("d".into(), b"buf_d".to_vec())
            ]
        );
        assert_eq!(db.kv_keys("col").await.unwrap(), vec!["a", "c", "d", "e"]);

        let sql_all = db
            .query_engine
            .execute_sql("SELECT key, value FROM col ORDER BY key")
            .await
            .unwrap();
        assert_eq!(
            sql_all.rows,
            [
                ("a", "buf_a"),
                ("c", "stored_c"),
                ("d", "buf_d"),
                ("e", "buf_e")
            ]
            .into_iter()
            .map(|(k, v)| vec![Value::String(k.into()), Value::String(v.into())])
            .collect::<Vec<_>>()
        );
    })
    .await;

    assert_eq!(
        db.kv_local.write_buf.lock_or_recover().ops.len(),
        ops_before
    );
    assert!(
        db.storage
            .get(Namespace::Kv, &kv_key("col", b"d"))
            .await
            .unwrap()
            .is_none()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn post_capture_writes_and_flush_stay_invisible_to_open_pin() {
    let db = open_unflushed_db().await;
    db.kv_put("col", "k1", b"v1_stored").await.unwrap();
    db.kv_put("col", "k2", b"v2_stored").await.unwrap();
    db.kv_flush().await.unwrap();
    db.kv_put("col", "k1", b"v1_buf").await.unwrap();
    db.kv_put("col", "k3", b"v3_buf").await.unwrap();

    let pin = snapshot_pin(&db).await;

    db.kv_put("col", "k1", b"v1_after").await.unwrap();
    db.kv_delete("col", "k2").await.unwrap();
    db.kv_delete("col", "k3").await.unwrap();
    db.kv_put("col", "k4", b"v4_after").await.unwrap();
    db.kv_flush().await.unwrap();
    db.kv_put("col", "k5", b"v5_unflushed").await.unwrap();

    let pinned = [
        ("k1", Some(b"v1_buf".as_slice())),
        ("k2", Some(b"v2_stored")),
        ("k3", Some(b"v3_buf")),
        ("k4", None),
        ("k5", None),
    ];
    with_snapshot_scope(pin, async {
        assert_gets(&db, &pinned).await;
        assert_eq!(
            db.kv_range_scan("col", None, None, None).await.unwrap(),
            pairs(&[("k1", "v1_buf"), ("k2", "v2_stored"), ("k3", "v3_buf")])
        );
        assert_eq!(db.kv_keys("col").await.unwrap(), vec!["k1", "k2", "k3"]);
    })
    .await;

    let latest = [
        ("k1", Some(b"v1_after".as_slice())),
        ("k2", None),
        ("k3", None),
        ("k4", Some(b"v4_after")),
        ("k5", Some(b"v5_unflushed")),
    ];
    assert_gets(&db, &latest).await;
    db.shutdown().await;
}

#[tokio::test]
async fn partial_kv_flush_clears_flushed_overlay_without_dropping_newer_entries() {
    use crate::query::kv_ops::source::{engine_source, order};

    let db = open_unflushed_db().await;
    db.kv_put("col", "k1", b"v1").await.unwrap();
    db.kv_put("col", "k2", b"v2_old").await.unwrap();
    db.kv_put("col", "k3", b"v3").await.unwrap();
    let flushed_prefix = db.kv_local.write_buf.lock_or_recover().ops.clone();
    assert_eq!(flushed_prefix.len(), 3);

    db.kv_put("col", "k2", b"v2_new").await.unwrap();
    db.kv_delete("col", "k3").await.unwrap();
    db.kv_put("col", "k4", b"v4").await.unwrap();

    let pin = snapshot_pin(&db).await;
    let lease = order(&db.kv_local, &db.fts_state.commits).await.unwrap();
    engine_source(&db.query_engine)
        .commit(flushed_prefix, lease, None, false, 3)
        .await
        .unwrap();

    {
        let buf = db.kv_local.write_buf.lock_or_recover();
        assert_eq!(buf.ops.len(), 3);
        assert!(!buf.overlay.contains_key(&kv_key("col", b"k1")));
        assert_eq!(
            buf.overlay.get(&kv_key("col", b"k2")),
            Some(&Some(encode_value(0, b"v2_new")))
        );
        assert_eq!(buf.overlay.get(&kv_key("col", b"k3")), Some(&None));
        assert_eq!(
            buf.overlay.get(&kv_key("col", b"k4")),
            Some(&Some(encode_value(0, b"v4")))
        );
    }

    let expected = [
        ("k1", Some(b"v1".as_slice())),
        ("k2", Some(b"v2_new")),
        ("k3", None),
        ("k4", Some(b"v4")),
    ];
    with_snapshot_scope(pin, assert_gets(&db, &expected)).await;
    assert_gets(&db, &expected).await;

    assert_eq!(db.kv_flush().await.unwrap(), 3);
    assert!(db.kv_local.write_buf.lock_or_recover().ops.is_empty());
    assert!(db.kv_local.write_buf.lock_or_recover().overlay.is_empty());
    assert_gets(&db, &expected).await;
    db.shutdown().await;
}
