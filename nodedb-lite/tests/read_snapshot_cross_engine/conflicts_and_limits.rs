// SPDX-License-Identifier: Apache-2.0

use nodedb_client::NodeDb;
use nodedb_lite::{
    Encryption, NodeDbLite, PagedbStorageDefault, SnapshotLimits, StorageEngine, TxnStatus,
};
use nodedb_types::error::ErrorCode;
use nodedb_types::value::Value;

use super::support::{doc_with, open_mem, sql, test_config};

#[tokio::test]
async fn structural_drop_and_begin_conflict_yield_write_conflict() {
    let db = open_mem().await;
    sql(&db, "CREATE COLLECTION docs").await;
    sql(&db, "CREATE COLLECTION drop_doc").await;
    sql(
        &db,
        "CREATE COLLECTION drop_kv (k TEXT NOT NULL PRIMARY KEY, v TEXT) WITH storage = 'kv'",
    )
    .await;
    db.document_put("docs", doc_with("d1", "n", Value::Integer(1)))
        .await
        .expect("seed docs");
    db.document_put("drop_doc", doc_with("x1", "n", Value::Integer(1)))
        .await
        .expect("seed drop_doc");
    db.kv_put("drop_kv", "k1", b"v1").await.expect("seed kv");

    let snap = db.read_snapshot().await.expect("capture snap");
    sql(&db, "DROP COLLECTION drop_doc").await;
    sql(&db, "DROP COLLECTION drop_kv").await;

    let doc_err = snap
        .document_get("drop_doc", "x1")
        .await
        .expect_err("dropped doc must invalidate");
    assert_eq!(doc_err.code(), ErrorCode::WRITE_CONFLICT);
    let sql_err = snap
        .execute_sql("SELECT id FROM drop_doc", &[])
        .await
        .expect_err("dropped sql must invalidate");
    assert_eq!(sql_err.code(), ErrorCode::WRITE_CONFLICT);
    let kv_err = snap
        .kv_get("drop_kv", "k1")
        .await
        .expect_err("dropped kv must invalidate");
    assert_eq!(kv_err.code(), ErrorCode::WRITE_CONFLICT);
    assert!(
        snap.document_get("docs", "d1")
            .await
            .expect("docs intact")
            .is_some()
    );
    drop(snap);

    // BEGIN read-then-write after concurrent commit fails with 40001 (WRITE_CONFLICT).
    let mut s_conflict = db.session();
    s_conflict.execute_sql("BEGIN", &[]).await.expect("begin");
    s_conflict
        .execute_sql("SELECT id FROM docs", &[])
        .await
        .expect("read inside begin");
    sql(&db, "INSERT INTO docs (id, n) VALUES ('ext', 2)").await;
    let conflict = s_conflict
        .execute_sql("INSERT INTO docs (id, n) VALUES ('mine', 3)", &[])
        .await
        .expect_err("read-then-write must conflict");
    assert_eq!(conflict.code(), ErrorCode::WRITE_CONFLICT);
    assert_eq!(s_conflict.status(), TxnStatus::Failed);
    s_conflict
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("rollback");

    // Write-only block succeeds even after a concurrent commit before the first write.
    let mut s_write_only = db.session();
    s_write_only.execute_sql("BEGIN", &[]).await.expect("begin");
    sql(&db, "INSERT INTO docs (id, n) VALUES ('ext2', 4)").await;
    s_write_only
        .execute_sql("INSERT INTO docs (id, n) VALUES ('wo', 5)", &[])
        .await
        .expect("write-only insert");
    s_write_only
        .execute_sql("COMMIT", &[])
        .await
        .expect("commit");

    // Non-conflicting read-then-write block succeeds.
    let mut s_rw = db.session();
    s_rw.execute_sql("BEGIN", &[]).await.expect("begin");
    s_rw.execute_sql("SELECT id FROM docs", &[])
        .await
        .expect("read");
    s_rw.execute_sql("INSERT INTO docs (id, n) VALUES ('rw', 6)", &[])
        .await
        .expect("non-conflicting write");
    s_rw.execute_sql("COMMIT", &[]).await.expect("commit");
}

#[tokio::test]
async fn retention_limits_expire_pins_and_compaction_reclaims_after_drop() {
    let payload = [0xCDu8; 1024];

    // 1. max_retained_bytes expires an open pin once deferred-free bytes cross the cap.
    let dir_bytes = tempfile::tempdir().expect("tempdir bytes");
    let storage_bytes =
        PagedbStorageDefault::open(dir_bytes.path().join("bytes.db"), Encryption::Plaintext)
            .await
            .expect("open storage");
    let db_bytes = NodeDbLite::open_with_config(
        storage_bytes,
        test_config(SnapshotLimits {
            max_retained_bytes: 8 * 1024,
            compaction_starvation: 100,
            ..SnapshotLimits::default()
        }),
    )
    .await
    .expect("open db");
    for i in 0u32..600 {
        db_bytes
            .kv_put("c", &format!("k{i:04}"), &payload)
            .await
            .expect("kv_put");
    }
    db_bytes.flush().await.expect("flush seed");

    let snap_bytes = db_bytes.read_snapshot().await.expect("capture snap");
    for i in 0u32..550 {
        db_bytes
            .kv_delete("c", &format!("k{i:04}"))
            .await
            .expect("kv_delete");
    }
    db_bytes.kv_flush().await.expect("kv_flush deletes");
    assert!(
        db_bytes
            .storage()
            .garbage_estimate()
            .await
            .expect("garbage_estimate")
            .retained_bytes
            > 8 * 1024
    );
    assert!(
        snap_bytes
            .kv_get("c", "k0599")
            .await
            .expect("active")
            .is_some()
    );

    db_bytes.flush().await.expect("flush triggers enforcement");
    let expired_bytes = snap_bytes
        .kv_get("c", "k0599")
        .await
        .expect_err("retained bytes limit expires pin");
    assert_eq!(expired_bytes.code(), ErrorCode::WRITE_CONFLICT);
    drop(snap_bytes);

    let reclaimed_bytes = db_bytes.compact().await.expect("compact after drop");
    assert!(!reclaimed_bytes.declined_readers_pinned);
    assert!(reclaimed_bytes.reclaimed_pages > 0 || reclaimed_bytes.file_bytes_freed > 0);
    db_bytes.shutdown().await;

    // 2. compaction_starvation expires open pins after consecutive skipped compactions.
    let dir_starve = tempfile::tempdir().expect("tempdir starve");
    let storage_starve =
        PagedbStorageDefault::open(dir_starve.path().join("starve.db"), Encryption::Plaintext)
            .await
            .expect("open storage");
    let db_starve = NodeDbLite::open_with_config(
        storage_starve,
        test_config(SnapshotLimits {
            compaction_starvation: 2,
            max_retained_bytes: u64::MAX,
            ..SnapshotLimits::default()
        }),
    )
    .await
    .expect("open db");
    for i in 0u32..600 {
        db_starve
            .kv_put("c", &format!("k{i:04}"), &payload)
            .await
            .expect("kv_put");
    }
    db_starve.flush().await.expect("flush seed");
    for i in 0u32..550 {
        db_starve
            .kv_delete("c", &format!("k{i:04}"))
            .await
            .expect("kv_delete");
    }
    db_starve.flush().await.expect("flush deletes");

    let snap_starve = db_starve.read_snapshot().await.expect("capture snap");
    let c1 = db_starve.compact().await.expect("compact 1");
    assert!(c1.declined_readers_pinned);
    assert!(
        snap_starve
            .kv_get("c", "k0599")
            .await
            .expect("active after 1")
            .is_some()
    );

    let c2 = db_starve.compact().await.expect("compact 2");
    assert!(c2.declined_readers_pinned);
    let expired_starve = snap_starve
        .kv_get("c", "k0599")
        .await
        .expect_err("starvation streak expires pin");
    assert_eq!(expired_starve.code(), ErrorCode::WRITE_CONFLICT);
    drop(snap_starve);

    let c3 = db_starve.compact().await.expect("compact after drop");
    assert!(!c3.declined_readers_pinned);
    assert!(c3.reclaimed_pages > 0 || c3.file_bytes_freed > 0);
    assert_eq!(
        db_starve
            .kv_get("c", "k0599")
            .await
            .expect("survivor")
            .as_deref(),
        Some(payload.as_slice())
    );
    db_starve.shutdown().await;
}
