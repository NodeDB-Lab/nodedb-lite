// SPDX-License-Identifier: Apache-2.0

//! Snapshot isolation tests for SQL statement snapshots and `BEGIN` blocks.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::value::Value;

use crate::config::LiteConfig;
use crate::error::{LiteError, TxnError};
use crate::nodedb::{LiteSession, NodeDbLite, TxnStatus};
use crate::query::txn::stage::TxnStage;
use crate::storage::pagedb_storage::PagedbStorageMem;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open_db() -> Db {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("in-memory storage");
    NodeDbLite::open(storage).await.expect("open db")
}

async fn open_unflushed_db() -> Db {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("in-memory storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open unflushed db")
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> nodedb_types::result::QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

async fn run(
    session: &mut LiteSession<'_, PagedbStorageMem>,
    query: &str,
) -> nodedb_types::result::QueryResult {
    session
        .execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

fn doc(id: &str, n: i64) -> Document {
    let mut doc = Document::new(id);
    doc.set("n", Value::Integer(n));
    doc
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn read_only_sql_runs_in_statement_snapshot_under_concurrent_writes() {
    use std::sync::atomic::{AtomicBool, Ordering};

    let db = open_db().await;
    for stmt in [
        "CREATE COLLECTION docs",
        "CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT)",
        "INSERT INTO docs (id, grp, val) VALUES ('a', 1, 100), ('b', 1, 0)",
        "INSERT INTO items (id, val) VALUES (1, 0)",
    ] {
        sql(&db, stmt).await;
    }

    let stop = Arc::new(AtomicBool::new(false));

    let writer_db = Arc::clone(&db);
    let writer = tokio::spawn(async move {
        let mut session = writer_db.session();
        for step in 1i64..=40 {
            let a_val = 100 - step;
            let b_val = step;
            run(&mut session, "BEGIN").await;
            run(
                &mut session,
                &format!("UPDATE docs SET val = {a_val} WHERE id = 'a'"),
            )
            .await;
            run(
                &mut session,
                &format!("UPDATE docs SET val = {b_val} WHERE id = 'b'"),
            )
            .await;
            run(
                &mut session,
                &format!("UPDATE items SET val = {b_val} WHERE id = 1"),
            )
            .await;
            run(&mut session, "COMMIT").await;
            tokio::task::yield_now().await;
        }
    });

    let mut readers = Vec::new();
    for _ in 0..2 {
        let reader_db = Arc::clone(&db);
        let reader_stop = Arc::clone(&stop);
        readers.push(tokio::spawn(async move {
            let mut reads = 0usize;
            while !reader_stop.load(Ordering::Relaxed) || reads == 0 {
                let self_join = reader_db
                    .execute_sql(
                        "SELECT a.val, b.val FROM docs a JOIN docs b ON a.grp = b.grp \
                         WHERE a.id = 'a' AND b.id = 'b'",
                        &[],
                    )
                    .await
                    .expect("self-join read must not hit RetryableRefusal");
                assert_eq!(self_join.rows.len(), 1);
                let (Value::Integer(av), Value::Integer(bv)) =
                    (&self_join.rows[0][0], &self_join.rows[0][1])
                else {
                    panic!("unexpected row shape: {:?}", self_join.rows);
                };
                assert_eq!(av + bv, 100, "self-join saw torn state: {av} + {bv}");

                let cross = reader_db
                    .execute_sql(
                        "SELECT d.val, i.val FROM docs d JOIN items i ON d.grp = i.id \
                         WHERE d.id = 'a'",
                        &[],
                    )
                    .await
                    .expect("multi-collection read must not hit RetryableRefusal");
                assert_eq!(cross.rows.len(), 1);
                let (Value::Integer(dv), Value::Integer(iv)) =
                    (&cross.rows[0][0], &cross.rows[0][1])
                else {
                    panic!("unexpected cross row: {:?}", cross.rows);
                };
                assert_eq!(
                    dv + iv,
                    100,
                    "cross-engine join saw torn state: {dv} + {iv}"
                );

                let desc = reader_db
                    .execute_sql("DESCRIBE items", &[])
                    .await
                    .expect("read-only DDL must succeed under concurrent writes");
                assert!(!desc.rows.is_empty());

                reads += 1;
                tokio::task::yield_now().await;
            }
            reads
        }));
    }

    writer.await.expect("writer finished");
    stop.store(true, Ordering::Relaxed);
    for reader in readers {
        assert!(reader.await.expect("reader finished") > 0);
    }
    assert_eq!(
        db.fts_state.commits.snapshots.open_pins(),
        0,
        "statement snapshots must release their pins on completion"
    );
}

#[tokio::test]
async fn begin_block_read_repeats_see_same_snapshot_across_concurrent_commits() {
    let db = open_unflushed_db().await;
    for stmt in [
        "CREATE COLLECTION docs",
        "CREATE TABLE items (id BIGINT PRIMARY KEY, val BIGINT)",
        "CREATE COLLECTION kv_col (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "INSERT INTO docs (id, n) VALUES ('a', 1)",
        "INSERT INTO items (id, val) VALUES (1, 10)",
    ] {
        sql(&db, stmt).await;
    }
    db.kv_put("kv_col", "k1", b"v1").await.expect("kv_put");

    let mut session = db.session();
    run(&mut session, "BEGIN").await;

    let first_docs = run(&mut session, "SELECT id, n FROM docs ORDER BY id").await;
    let first_items = run(&mut session, "SELECT id, val FROM items ORDER BY id").await;
    let first_kv = run(&mut session, "SELECT key, value FROM kv_col ORDER BY key").await;
    assert_eq!(first_docs.rows.len(), 1);
    assert_eq!(
        first_items.rows,
        vec![vec![Value::Integer(1), Value::Integer(10)]]
    );
    assert_eq!(
        first_kv.rows,
        vec![vec![Value::String("k1".into()), Value::String("v1".into())]]
    );

    // Concurrent writes across document, strict, and buffered KV.
    sql(&db, "INSERT INTO docs (id, n) VALUES ('b', 2)").await;
    sql(&db, "UPDATE items SET val = 99 WHERE id = 1").await;
    db.kv_put("kv_col", "k1", b"v2").await.expect("kv_put v2");
    db.kv_put("kv_col", "k2", b"v2").await.expect("kv_put k2");

    // Repeated reads inside the BEGIN block see the original snapshot.
    let repeat_docs = run(&mut session, "SELECT id, n FROM docs ORDER BY id").await;
    let repeat_items = run(&mut session, "SELECT id, val FROM items ORDER BY id").await;
    let repeat_kv = run(&mut session, "SELECT key, value FROM kv_col ORDER BY key").await;
    assert_eq!(repeat_docs.rows, first_docs.rows);
    assert_eq!(repeat_items.rows, first_items.rows);
    assert_eq!(repeat_kv.rows, first_kv.rows);

    run(&mut session, "COMMIT").await;
    assert_eq!(db.fts_state.commits.snapshots.open_pins(), 0);

    // Reads after COMMIT observe the concurrent commits.
    let after = sql(&db, "SELECT id FROM docs ORDER BY id").await;
    assert_eq!(
        after.rows,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("b".into())]
        ]
    );
}

#[tokio::test]
async fn transaction_api_reads_before_first_write_keep_snapshot_and_detect_conflict() {
    let db = open_db().await;
    db.document_put("docs", doc("a", 1)).await.expect("seed");

    let mut tx = db.begin();
    let d1 = tx
        .document_get("docs", "a")
        .await
        .expect("tx get 1")
        .expect("exists");
    assert_eq!(d1.get("n"), Some(&Value::Integer(1)));

    // Concurrent update outside the transaction.
    db.document_put("docs", doc("a", 42))
        .await
        .expect("concurrent put");

    // Repeated API read in the block still sees n = 1.
    let d2 = tx
        .document_get("docs", "a")
        .await
        .expect("tx get 2")
        .expect("exists");
    assert_eq!(d2.get("n"), Some(&Value::Integer(1)));

    // First write after concurrent commit fails with WRITE_CONFLICT (40001).
    let err = tx
        .document_put("docs", doc("b", 2))
        .await
        .expect_err("read-then-write must conflict");
    assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    assert_eq!(tx.status(), TxnStatus::Failed);
    tx.rollback().await.expect("rollback");
    assert_eq!(db.fts_state.commits.snapshots.open_pins(), 0);
}

#[tokio::test]
async fn begin_read_then_write_after_concurrent_commit_fails_with_40001() {
    let db = open_db().await;
    sql(&db, "CREATE COLLECTION docs").await;
    sql(&db, "INSERT INTO docs (id, n) VALUES ('a', 1)").await;
    db.fts_state.mark_checkpoint_trusted();

    // Direct engine test verifies exact TxnError::SerializationFailure (SQLSTATE 40001).
    let mut stage = TxnStage::begin(&db.query_engine);
    db.query_engine
        .execute_in_block(&mut stage, "SELECT id FROM docs", &[])
        .await
        .expect("initial read");
    sql(&db, "INSERT INTO docs (id, n) VALUES ('ext', 9)").await;
    let err = db
        .query_engine
        .execute_in_block(
            &mut stage,
            "INSERT INTO docs (id, n) VALUES ('mine', 2)",
            &[],
        )
        .await
        .expect_err("first write after concurrent commit must fail");
    assert!(
        matches!(
            &err,
            LiteError::Transaction(e @ TxnError::SerializationFailure { .. }) if e.sqlstate() == "40001"
        ),
        "unexpected error: {err:?}"
    );
    assert!(
        db.fts_state.checkpoint_trusted(),
        "40001 refusal before begin_write must preserve text checkpoint trust"
    );
    stage.rollback().expect("rollback stage");

    // Session-level test verifies error code and aborted block state.
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "SELECT id FROM docs").await;
    sql(&db, "INSERT INTO docs (id, n) VALUES ('ext2', 10)").await;
    let err = session
        .execute_sql("INSERT INTO docs (id, n) VALUES ('mine2', 3)", &[])
        .await
        .expect_err("session write must conflict");
    assert_eq!(err.code(), ErrorCode::WRITE_CONFLICT);
    assert_eq!(session.status(), TxnStatus::Failed);
    run(&mut session, "ROLLBACK").await;
    assert_eq!(db.fts_state.commits.snapshots.open_pins(), 0);
}

#[tokio::test]
async fn buffered_kv_write_triggers_40001_on_read_then_write_block() {
    let db = open_unflushed_db().await;
    sql(&db, "CREATE COLLECTION docs").await;
    sql(
        &db,
        "CREATE COLLECTION kv_col (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
    )
    .await;
    db.kv_put("kv_col", "k1", b"v1").await.expect("seed kv");

    // Buffered kv_put after block read triggers 40001.
    let mut s1 = db.session();
    run(&mut s1, "BEGIN").await;
    run(&mut s1, "SELECT key, value FROM kv_col").await;
    db.kv_put("kv_col", "k1", b"v2").await.expect("buffer put");
    let err1 = s1
        .execute_sql("INSERT INTO docs (id, n) VALUES ('d1', 1)", &[])
        .await
        .expect_err("kv_buffer_put must bump source_seq");
    assert_eq!(err1.code(), ErrorCode::WRITE_CONFLICT);
    run(&mut s1, "ROLLBACK").await;

    // Buffered kv_delete after block read triggers 40001.
    let mut s2 = db.session();
    run(&mut s2, "BEGIN").await;
    run(&mut s2, "SELECT key, value FROM kv_col").await;
    db.kv_delete("kv_col", "k1").await.expect("buffer delete");
    let err2 = s2
        .execute_sql("INSERT INTO docs (id, n) VALUES ('d2', 2)", &[])
        .await
        .expect_err("buffered kv_delete must bump source_seq");
    assert_eq!(err2.code(), ErrorCode::WRITE_CONFLICT);
    run(&mut s2, "ROLLBACK").await;
}

#[tokio::test]
async fn write_only_and_non_conflicting_read_then_write_blocks_succeed() {
    let db = open_db().await;
    sql(&db, "CREATE COLLECTION docs").await;
    sql(&db, "INSERT INTO docs (id, n) VALUES ('a', 1)").await;

    // Write-only block succeeds even after a concurrent commit between BEGIN and first write.
    let mut write_only = db.session();
    run(&mut write_only, "BEGIN").await;
    sql(&db, "INSERT INTO docs (id, n) VALUES ('ext', 2)").await;
    run(&mut write_only, "INSERT INTO docs (id, n) VALUES ('w1', 3)").await;
    run(&mut write_only, "COMMIT").await;

    // Read-then-write without intervening concurrent commit succeeds.
    let mut read_write = db.session();
    run(&mut read_write, "BEGIN").await;
    let seen = run(&mut read_write, "SELECT id FROM docs ORDER BY id").await;
    assert_eq!(seen.rows.len(), 3);
    run(&mut read_write, "INSERT INTO docs (id, n) VALUES ('rw', 4)").await;
    run(&mut read_write, "COMMIT").await;

    let all = sql(&db, "SELECT id FROM docs ORDER BY id").await;
    assert_eq!(
        all.rows,
        vec![
            vec![Value::String("a".into())],
            vec![Value::String("ext".into())],
            vec![Value::String("rw".into())],
            vec![Value::String("w1".into())],
        ]
    );
    assert_eq!(db.fts_state.commits.snapshots.open_pins(), 0);
}

#[tokio::test]
async fn begin_block_releases_pin_and_advances_horizon_on_commit_rollback_and_drop() {
    let db = open_db().await;
    sql(&db, "CREATE COLLECTION hist WITH (bitemporal=true)").await;
    sql(&db, "INSERT INTO hist (id, v) VALUES ('a', 1)").await;
    let snapshots = &db.fts_state.commits.snapshots;

    // 1. Read-only BEGIN + COMMIT releases pin and advances horizon.
    let mut s1 = db.session();
    run(&mut s1, "BEGIN").await;
    run(&mut s1, "SELECT id FROM hist").await;
    assert_eq!(snapshots.open_pins(), 1);
    let h1 = snapshots.horizon();
    sql(&db, "INSERT INTO hist (id, v) VALUES ('b', 2)").await;
    assert_eq!(snapshots.horizon(), h1, "open pin must hold horizon");
    run(&mut s1, "COMMIT").await;
    assert_eq!(snapshots.open_pins(), 0);
    assert!(snapshots.horizon() > h1, "COMMIT must advance horizon");

    // 2. Read-only BEGIN + ROLLBACK releases pin and advances horizon.
    let mut s2 = db.session();
    run(&mut s2, "BEGIN").await;
    run(&mut s2, "SELECT id FROM hist").await;
    assert_eq!(snapshots.open_pins(), 1);
    let h2 = snapshots.horizon();
    sql(&db, "INSERT INTO hist (id, v) VALUES ('c', 3)").await;
    assert_eq!(snapshots.horizon(), h2);
    run(&mut s2, "ROLLBACK").await;
    assert_eq!(snapshots.open_pins(), 0);
    assert!(snapshots.horizon() > h2, "ROLLBACK must advance horizon");

    // 3. Dropped Transaction releases pin and advances horizon.
    let h3 = {
        let mut tx = db.begin();
        tx.document_get("hist", "a").await.expect("tx get");
        assert_eq!(snapshots.open_pins(), 1);
        let h = snapshots.horizon();
        sql(&db, "INSERT INTO hist (id, v) VALUES ('d', 4)").await;
        assert_eq!(snapshots.horizon(), h);
        h
    };
    assert_eq!(snapshots.open_pins(), 0);
    assert!(snapshots.horizon() > h3, "Drop must advance horizon");

    // 4. Read-then-write releases pin at first write and advances horizon at COMMIT.
    let mut s4 = db.session();
    run(&mut s4, "BEGIN").await;
    run(&mut s4, "SELECT id FROM hist").await;
    assert_eq!(snapshots.open_pins(), 1);
    let h4 = snapshots.horizon();
    run(&mut s4, "INSERT INTO hist (id, v) VALUES ('e', 5)").await;
    assert_eq!(snapshots.open_pins(), 0, "first write drops block pin");
    run(&mut s4, "COMMIT").await;
    assert!(snapshots.horizon() > h4);
}
