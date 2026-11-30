// SPDX-License-Identifier: Apache-2.0

//! End-to-end integration tests for strict `GENERATED ALWAYS AS (...)` columns.

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault};
use nodedb_types::error::{ErrorCode, ErrorDetails, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageDefault>>;

async fn open(path: &Path) -> Db {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn fresh(name: &str) -> (tempfile::TempDir, Db) {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join(format!("{name}.db"))).await;
    (dir, db)
}

async fn exec(db: &Db, sql: &str) {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

async fn failure(db: &Db, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: expected failure"))
}

async fn cell_i64(db: &Db, sql: &str) -> i64 {
    let res = db
        .execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    assert_eq!(res.rows.len(), 1, "{sql}: {:?}", res.rows);
    match res.rows[0].first() {
        Some(Value::Integer(v)) => *v,
        other => panic!("{sql}: expected Integer, got {other:?}"),
    }
}

async fn assert_refused_generated(db: &Db, sql: &str, col: &str) {
    let err = failure(db, sql).await;
    assert_eq!(err.code(), ErrorCode::CONSTRAINT_VIOLATION, "{sql}: {err}");
    assert!(
        matches!(
            err.details(),
            ErrorDetails::ConstraintViolation { constraint, .. } if constraint == "generated_always"
        ),
        "{sql}: {err:?}"
    );
    assert!(err.message().contains(&format!("'{col}'")), "{sql}: {err}");
}

#[tokio::test]
async fn create_and_reopen_persist_strict_generated_columns() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("strict_gen_reopen.db");

    {
        let db = open(&path).await;
        exec(
            &db,
            "CREATE TABLE orders (
                id BIGINT PRIMARY KEY,
                price BIGINT NOT NULL,
                qty BIGINT NOT NULL,
                total BIGINT GENERATED ALWAYS AS (price * qty) STORED,
                doubled BIGINT GENERATED ALWAYS AS (total * 2)
            )",
        )
        .await;
        exec(
            &db,
            "CREATE COLLECTION items (
                id BIGINT PRIMARY KEY,
                n BIGINT,
                twice BIGINT GENERATED ALWAYS AS (n * 2) VIRTUAL
            ) WITH (engine='strict')",
        )
        .await;
        exec(&db, "INSERT INTO orders (id, price, qty) VALUES (1, 10, 3)").await;
        exec(&db, "INSERT INTO items (id, n) VALUES (1, 7)").await;
        assert_eq!(
            cell_i64(&db, "SELECT total FROM orders WHERE id = 1").await,
            30
        );
        assert_eq!(
            cell_i64(&db, "SELECT doubled FROM orders WHERE id = 1").await,
            60
        );
        assert_eq!(
            cell_i64(&db, "SELECT twice FROM items WHERE id = 1").await,
            14
        );
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    let db = open(&path).await;
    let orders_schema = db.strict_engine().schema("orders").expect("orders schema");
    assert!(orders_schema.columns[3].generated_expr.is_some());
    assert!(orders_schema.columns[4].generated_expr.is_some());
    let items_schema = db.strict_engine().schema("items").expect("items schema");
    assert!(items_schema.columns[2].generated_expr.is_some());

    assert_eq!(
        cell_i64(&db, "SELECT doubled FROM orders WHERE id = 1").await,
        60
    );
    exec(&db, "UPDATE orders SET price = 20 WHERE id = 1").await;
    assert_eq!(
        cell_i64(&db, "SELECT total FROM orders WHERE id = 1").await,
        60
    );
    assert_eq!(
        cell_i64(&db, "SELECT doubled FROM orders WHERE id = 1").await,
        120
    );
    assert_refused_generated(
        &db,
        "INSERT INTO orders (id, price, qty, total) VALUES (2, 1, 2, 99)",
        "total",
    )
    .await;
    assert_refused_generated(&db, "UPDATE items SET twice = 5 WHERE id = 1", "twice").await;
    db.shutdown().await;
}

#[tokio::test]
async fn insert_upsert_and_on_conflict_enforce_generated_rules() {
    let (_dir, db) = fresh("ins_ups").await;
    exec(
        &db,
        "CREATE TABLE t (
            id BIGINT PRIMARY KEY,
            n BIGINT,
            twice BIGINT GENERATED ALWAYS AS (n * 2)
        )",
    )
    .await;

    // Positional and named inserts omitting the generated column compute it.
    exec(&db, "INSERT INTO t VALUES (1, 10)").await;
    exec(&db, "INSERT INTO t (id, n) VALUES (2, 15)").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 20);
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 2").await, 30);

    // Supplied generated column refused across named, positional, UPSERT, and ON CONFLICT.
    for sql in [
        "INSERT INTO t (id, n, twice) VALUES (3, 5, 99)",
        "INSERT INTO t VALUES (3, 5, 99)",
        "UPSERT INTO t (id, n, twice) VALUES (1, 5, 99)",
        "UPSERT INTO t (id, n, twice) VALUES (3, 5, 99)",
        "INSERT INTO t (id, n, twice) VALUES (1, 5, 99) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO t (id, n, twice) VALUES (3, 5, 99) ON CONFLICT (id) DO NOTHING",
        "INSERT INTO t (id, n, twice) VALUES (1, 5, 99) ON CONFLICT (id) DO UPDATE SET n = EXCLUDED.n",
        "INSERT INTO t (id, n) VALUES (1, 5) ON CONFLICT (id) DO UPDATE SET twice = 99",
        "INSERT INTO t (id, n) VALUES (99, 5) ON CONFLICT (id) DO UPDATE SET twice = 99",
    ] {
        assert_refused_generated(&db, sql, "twice").await;
    }
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 20);

    // Valid ON CONFLICT DO NOTHING leaves existing row unchanged.
    exec(
        &db,
        "INSERT INTO t (id, n) VALUES (1, 50) ON CONFLICT (id) DO NOTHING",
    )
    .await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 20);

    // Valid UPSERT computes on insert and recomputes on conflict.
    exec(&db, "UPSERT INTO t (id, n) VALUES (3, 7)").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 3").await, 14);
    exec(&db, "UPSERT INTO t (id, n) VALUES (3, 8)").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 3").await, 16);

    // Valid ON CONFLICT DO UPDATE recomputes generated column.
    exec(
        &db,
        "INSERT INTO t (id, n) VALUES (3, 4) ON CONFLICT (id) DO UPDATE SET n = n + EXCLUDED.n",
    )
    .await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 3").await, 24);
    db.shutdown().await;
}

#[tokio::test]
async fn insert_select_update_and_merge_refuse_and_recompute_including_zero_match() {
    let (_dir, db) = fresh("dml_all").await;
    exec(
        &db,
        "CREATE TABLE t (
            id BIGINT PRIMARY KEY,
            n BIGINT,
            twice BIGINT GENERATED ALWAYS AS (n * 2),
            quad BIGINT GENERATED ALWAYS AS (twice * 2)
        )",
    )
    .await;
    exec(
        &db,
        "CREATE TABLE empty_t (
            id BIGINT PRIMARY KEY,
            n BIGINT,
            twice BIGINT GENERATED ALWAYS AS (n * 2)
        )",
    )
    .await;
    exec(
        &db,
        "CREATE TABLE src (id BIGINT PRIMARY KEY, n BIGINT, twice BIGINT)",
    )
    .await;
    exec(
        &db,
        "CREATE TABLE empty_src (id BIGINT PRIMARY KEY, n BIGINT, twice BIGINT)",
    )
    .await;
    exec(&db, "INSERT INTO src (id, n, twice) VALUES (1, 10, 99)").await;

    // INSERT ... SELECT refusals (full source, empty source, WHERE 1=0, LIMIT 0, SELECT *).
    for sql in [
        "INSERT INTO t (id, n, twice) SELECT id, n, twice FROM src",
        "INSERT INTO t (id, n, twice) SELECT id, n, twice FROM empty_src",
        "INSERT INTO t (id, n, twice) SELECT id, n, twice FROM src WHERE 1 = 0",
        "INSERT INTO t (id, n, twice) SELECT id, n, twice FROM src LIMIT 0",
        "INSERT INTO t SELECT * FROM empty_src",
    ] {
        assert_refused_generated(&db, sql, "twice").await;
    }

    // Valid INSERT ... SELECT computes chained generated columns.
    exec(&db, "INSERT INTO t (id, n) SELECT id, n FROM src").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 20);
    assert_eq!(cell_i64(&db, "SELECT quad FROM t WHERE id = 1").await, 40);

    // Point and predicate UPDATE refusals (matching and zero-match).
    for sql in [
        "UPDATE t SET twice = 5 WHERE id = 1",
        "UPDATE t SET twice = 5 WHERE id = 999",
        "UPDATE t SET twice = 5 WHERE n = 10",
        "UPDATE t SET twice = 5 WHERE n = 999",
    ] {
        assert_refused_generated(&db, sql, "twice").await;
    }

    // Valid point and predicate UPDATE recompute chained generated columns.
    exec(&db, "UPDATE t SET n = 12 WHERE id = 1").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 24);
    assert_eq!(cell_i64(&db, "SELECT quad FROM t WHERE id = 1").await, 48);
    exec(&db, "UPDATE t SET n = 15 WHERE n = 12").await;
    assert_eq!(cell_i64(&db, "SELECT quad FROM t WHERE id = 1").await, 60);

    // UPDATE ... FROM refusals (empty source, empty target, disjoint join key).
    exec(&db, "CREATE TABLE uf_src (id BIGINT PRIMARY KEY, n BIGINT)").await;
    exec(&db, "INSERT INTO uf_src (id, n) VALUES (2, 7)").await;
    for sql in [
        "UPDATE t SET twice = 5 FROM empty_src AS s WHERE t.id = s.id",
        "UPDATE empty_t SET twice = 5 FROM uf_src AS s WHERE empty_t.id = s.id",
        "UPDATE t SET twice = 5 FROM uf_src AS s WHERE t.id = s.id",
    ] {
        assert_refused_generated(&db, sql, "twice").await;
    }

    // Valid UPDATE ... FROM recomputes chained generated columns.
    exec(&db, "INSERT INTO uf_src (id, n) VALUES (1, 5)").await;
    exec(
        &db,
        "UPDATE t SET n = s.n FROM uf_src AS s WHERE t.id = s.id",
    )
    .await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 10);
    assert_eq!(cell_i64(&db, "SELECT quad FROM t WHERE id = 1").await, 20);

    // MERGE refusals (empty source, unmatched source, unsatisfiable predicate).
    for sql in [
        "MERGE INTO t AS dst USING (SELECT id, n FROM empty_src) AS s ON dst.id = s.id \
         WHEN NOT MATCHED THEN INSERT (id, n, twice) VALUES (s.id, s.n, 1)",
        "MERGE INTO t AS dst USING (SELECT id, n FROM empty_src) AS s ON dst.id = s.id \
         WHEN MATCHED THEN UPDATE SET twice = 5",
        "MERGE INTO t AS dst USING (SELECT id, n FROM uf_src) AS s ON dst.id = s.id \
         WHEN MATCHED AND 1 = 0 THEN UPDATE SET twice = 5",
    ] {
        assert_refused_generated(&db, sql, "twice").await;
    }

    // Valid MERGE computes on insert and recomputes on update.
    exec(
        &db,
        "MERGE INTO t AS dst USING (SELECT id, n FROM uf_src) AS s ON dst.id = s.id \
         WHEN MATCHED THEN UPDATE SET n = s.n + 1 \
         WHEN NOT MATCHED THEN INSERT (id, n) VALUES (s.id, s.n)",
    )
    .await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 12);
    assert_eq!(cell_i64(&db, "SELECT quad FROM t WHERE id = 1").await, 24);
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 2").await, 14);
    assert_eq!(cell_i64(&db, "SELECT quad FROM t WHERE id = 2").await, 28);
    db.shutdown().await;
}

#[tokio::test]
async fn alter_add_column_generated_strict_and_rejected_columnar_kv() {
    let (_dir, db) = fresh("alter_gen").await;
    exec(&db, "CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT)").await;
    exec(&db, "INSERT INTO t (id, n) VALUES (1, 5)").await;

    // Unknown dependency and self-cycle refused before persisting.
    let bad_dep = failure(
        &db,
        "ALTER TABLE t ADD COLUMN bad BIGINT GENERATED ALWAYS AS (missing + 1)",
    )
    .await;
    assert_eq!(bad_dep.code(), ErrorCode::BAD_REQUEST, "{bad_dep}");

    let self_cyc = failure(
        &db,
        "ALTER TABLE t ADD COLUMN self_cyc BIGINT GENERATED ALWAYS AS (self_cyc + 1)",
    )
    .await;
    assert_eq!(self_cyc.code(), ErrorCode::BAD_REQUEST, "{self_cyc}");

    // Valid ALTER ADD COLUMN with generated column.
    exec(
        &db,
        "ALTER TABLE t ADD COLUMN twice BIGINT GENERATED ALWAYS AS (n * 2)",
    )
    .await;
    exec(&db, "INSERT INTO t (id, n) VALUES (2, 9)").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 2").await, 18);
    exec(&db, "UPDATE t SET n = 6 WHERE id = 1").await;
    assert_eq!(cell_i64(&db, "SELECT twice FROM t WHERE id = 1").await, 12);

    // Columnar ALTER ADD COLUMN and KV CREATE with generated column refused with 0A000.
    exec(
        &db,
        "CREATE COLLECTION col_tbl (id BIGINT PRIMARY KEY, n BIGINT) WITH (engine='columnar')",
    )
    .await;
    let col_err = failure(
        &db,
        "ALTER TABLE col_tbl ADD COLUMN twice BIGINT GENERATED ALWAYS AS (n * 2)",
    )
    .await;
    assert_eq!(col_err.code(), ErrorCode::SQL_NOT_ENABLED, "{col_err}");

    let kv_err = failure(
        &db,
        "CREATE COLLECTION kv_gen (id TEXT PRIMARY KEY, n BIGINT, twice BIGINT GENERATED ALWAYS AS (n * 2)) WITH (engine='kv')",
    )
    .await;
    assert_eq!(kv_err.code(), ErrorCode::SQL_NOT_ENABLED, "{kv_err}");
    db.shutdown().await;
}
