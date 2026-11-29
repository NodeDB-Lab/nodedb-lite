// SPDX-License-Identifier: Apache-2.0

//! Writes on a columnar collection whose primary key spans two columns.
//!
//! A row is unique on every key column, and every key column is NOT NULL.
//! A delete or update binds each matched row by all of its key columns.
//! A composite key is refused off the columnar engine with `0A000`, and a
//! CONVERT of a composite-key collection is refused with `0A000`.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test columnar_composite_key

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageMem>>;

async fn open() -> Db {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn exec(db: &Db, sql: &str) -> u64 {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows_affected
}

/// The error `sql` fails with.
async fn failure(db: &Db, sql: &str) -> NodeDbError {
    db.execute_sql(sql, &[])
        .await
        .err()
        .unwrap_or_else(|| panic!("{sql}: the statement must fail"))
}

/// A cell as its text form. NULL reads as "".
fn text(cell: &Value) -> String {
    match cell {
        Value::Null => String::new(),
        Value::Integer(n) => n.to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other:?}"),
    }
}

/// `region`, `id` and `x` of every row joined by tabs, in key order.
async fn rows(db: &Db, name: &str) -> Vec<String> {
    let sql = format!("SELECT region, id, x FROM {name} ORDER BY region, id");
    db.execute_sql(&sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .rows
        .iter()
        .map(|row| row.iter().map(text).collect::<Vec<_>>().join("\t"))
        .collect()
}

fn texts(rows: &[&str]) -> Vec<String> {
    rows.iter().map(|row| row.to_string()).collect()
}

/// Create `name` keyed by `(region, id)` with rows `(eu,1)` and `(eu,2)`.
async fn create(db: &Db, name: &str) {
    exec(
        db,
        &format!(
            "CREATE COLLECTION {name} (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
             WITH (engine='columnar')"
        ),
    )
    .await;
    exec(
        db,
        &format!("INSERT INTO {name} (region, id, x) VALUES ('eu', 1, 10), ('eu', 2, 20)"),
    )
    .await;
}

/// Create `name` with rows `(eu,1) (us,1) (eu,2) (us,2) (eu,3)`.
async fn seed(db: &Db, name: &str) {
    create(db, name).await;
    exec(
        db,
        &format!(
            "INSERT INTO {name} (region, id, x) VALUES ('us', 1, 11), ('us', 2, 21), ('eu', 3, 30)"
        ),
    )
    .await;
}

/// The error is `0A000` and names the composite key.
fn assert_composite_refusal(error: &NodeDbError, context: &str) {
    assert_eq!(
        error.code(),
        ErrorCode::SQL_NOT_ENABLED,
        "{context}: {error}"
    );
    assert!(
        error.message().contains("composite PRIMARY KEY"),
        "{context}: {error}"
    );
}

#[tokio::test]
async fn rows_sharing_one_key_column_are_distinct_and_the_full_key_is_unique() {
    let db = open().await;
    create(&db, "cckw_unique").await;

    let duplicate = failure(
        &db,
        "INSERT INTO cckw_unique (region, id, x) VALUES ('eu', 1, 99)",
    )
    .await;
    assert!(
        duplicate.is_constraint_violation(),
        "the full key (eu,1) repeats: {duplicate}"
    );
    assert_eq!(
        rows(&db, "cckw_unique").await,
        texts(&["eu\t1\t10", "eu\t2\t20"])
    );
}

#[tokio::test]
async fn every_key_column_is_not_null() {
    let db = open().await;
    create(&db, "cckw_null").await;

    let omitted = db
        .execute_sql("INSERT INTO cckw_null (region, x) VALUES ('us', 5)", &[])
        .await;
    assert!(omitted.is_err(), "the second key column is omitted");
    let nulled = failure(
        &db,
        "UPDATE cckw_null SET id = NULL WHERE region = 'eu' AND id = 1",
    )
    .await;
    assert!(
        nulled.to_string().contains("'id'"),
        "the second key column cannot be set to NULL: {nulled}"
    );
    assert_eq!(
        rows(&db, "cckw_null").await,
        texts(&["eu\t1\t10", "eu\t2\t20"])
    );
}

#[tokio::test]
async fn merge_and_update_from_refuse_a_composite_key_target() {
    let db = open().await;
    create(&db, "cckw_target").await;
    exec(
        &db,
        "CREATE COLLECTION cckw_src (id TEXT PRIMARY KEY, region TEXT, x INT)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO cckw_src (id, region, x) VALUES ('s1', 'eu', 7)",
    )
    .await;

    let merge = db
        .execute_sql(
            "MERGE INTO cckw_target t USING cckw_src s ON t.region = s.region \
             WHEN MATCHED THEN UPDATE SET x = s.x",
            &[],
        )
        .await;
    assert!(merge.is_err(), "MERGE keys its target by one column");
    let update_from = db
        .execute_sql(
            "UPDATE cckw_target SET x = s.x FROM cckw_src s \
             WHERE cckw_target.region = s.region",
            &[],
        )
        .await;
    assert!(
        update_from.is_err(),
        "UPDATE ... FROM keys its target by one column"
    );
    assert_eq!(
        rows(&db, "cckw_target").await,
        texts(&["eu\t1\t10", "eu\t2\t20"])
    );
}

#[tokio::test]
async fn a_composite_key_is_refused_off_the_columnar_engine() {
    let db = open().await;
    let statements = [
        "CREATE COLLECTION cckw_doc (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT)",
        "CREATE COLLECTION cckw_schemaless (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='document_schemaless')",
        "CREATE TABLE cckw_strict (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT)",
        "CREATE COLLECTION cckw_kv (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='kv')",
        "CREATE COLLECTION cckw_ts (time TIMESTAMP PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='timeseries')",
        "CREATE TIMESERIES COLLECTION cckw_ts_short \
         (time TIMESTAMP PRIMARY KEY, id INT PRIMARY KEY, x INT)",
    ];
    for statement in statements {
        let error = failure(&db, statement).await;
        assert_composite_refusal(&error, statement);
    }
}

#[tokio::test]
async fn convert_refuses_a_composite_key_collection() {
    let db = open().await;
    create(&db, "cckw_convert").await;
    let statements = [
        "CONVERT COLLECTION cckw_convert TO document_schemaless",
        "CONVERT COLLECTION cckw_convert TO strict (region TEXT PRIMARY KEY, x INT)",
        "CONVERT COLLECTION cckw_convert TO columnar (region TEXT PRIMARY KEY, x INT)",
    ];
    for statement in statements {
        let error = failure(&db, statement).await;
        assert_composite_refusal(&error, statement);
    }
    assert_eq!(
        rows(&db, "cckw_convert").await,
        texts(&["eu\t1\t10", "eu\t2\t20"])
    );
}

#[tokio::test]
async fn convert_to_strict_refuses_a_composite_target_key() {
    let db = open().await;
    exec(&db, "CREATE COLLECTION cckw_docs").await;
    exec(
        &db,
        "INSERT INTO cckw_docs (id, region, x) VALUES ('d1', 'eu', 1)",
    )
    .await;
    let statement = "CONVERT COLLECTION cckw_docs TO strict \
                     (region TEXT PRIMARY KEY, id TEXT PRIMARY KEY, x INT)";
    let error = failure(&db, statement).await;
    assert_composite_refusal(&error, statement);
}

#[tokio::test]
async fn a_delete_by_the_full_composite_key_removes_that_row() {
    let db = open().await;
    seed(&db, "cck_full").await;

    assert_eq!(
        exec(&db, "DELETE FROM cck_full WHERE region = 'us' AND id = 1").await,
        1,
        "the row (us,1)"
    );
    assert_eq!(
        exec(&db, "DELETE FROM cck_full WHERE region = 'eu' AND id = 3").await,
        1,
        "the row (eu,3)"
    );
    assert_eq!(
        rows(&db, "cck_full").await,
        texts(&["eu\t1\t10", "eu\t2\t20", "us\t2\t21"])
    );
}

#[tokio::test]
async fn a_delete_by_one_key_column_removes_every_row_it_matches() {
    let db = open().await;
    seed(&db, "cck_part").await;

    assert_eq!(
        exec(&db, "DELETE FROM cck_part WHERE id = 1").await,
        2,
        "(eu,1) and (us,1) share id 1"
    );
    assert_eq!(
        exec(&db, "DELETE FROM cck_part WHERE region = 'us'").await,
        1,
        "(us,2) is the one us row left"
    );
    assert_eq!(
        rows(&db, "cck_part").await,
        texts(&["eu\t2\t20", "eu\t3\t30"])
    );
}

#[tokio::test]
async fn a_composite_key_delete_in_a_transaction_commits() {
    let db = open().await;
    seed(&db, "cck_txn").await;

    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    let deleted = session
        .execute_sql("DELETE FROM cck_txn WHERE region = 'eu'", &[])
        .await
        .expect("delete");
    assert_eq!(deleted.rows_affected, 3, "(eu,1) (eu,2) and (eu,3)");
    session.execute_sql("COMMIT", &[]).await.expect("commit");

    assert_eq!(
        rows(&db, "cck_txn").await,
        texts(&["us\t1\t11", "us\t2\t21"])
    );
}

#[tokio::test]
async fn an_update_binds_each_row_by_every_key_column() {
    let db = open().await;
    seed(&db, "cck_update").await;

    assert_eq!(
        exec(
            &db,
            "UPDATE cck_update SET x = 99 WHERE region = 'eu' AND id = 1"
        )
        .await,
        1,
        "only (eu,1)"
    );
    assert_eq!(
        exec(&db, "UPDATE cck_update SET x = 0 WHERE id = 2").await,
        2,
        "(eu,2) and (us,2) share id 2"
    );
    assert_eq!(
        rows(&db, "cck_update").await,
        texts(&[
            "eu\t1\t99",
            "eu\t2\t0",
            "eu\t3\t30",
            "us\t1\t11",
            "us\t2\t0"
        ])
    );
}

#[tokio::test]
async fn a_bitemporal_truncate_closes_every_composite_key() {
    let db = open().await;
    exec(
        &db,
        "CREATE COLLECTION cck_trunc (region TEXT PRIMARY KEY, id INT PRIMARY KEY, x INT) \
         WITH (engine='columnar', bitemporal=true)",
    )
    .await;
    exec(
        &db,
        "INSERT INTO cck_trunc (region, id, x) VALUES ('eu', 1, 10), ('us', 1, 11)",
    )
    .await;
    exec(&db, "TRUNCATE cck_trunc").await;
    assert!(rows(&db, "cck_trunc").await.is_empty());
}

/// A read by part of the key returns every row that part matches. A read
/// by the full key returns that one row.
#[tokio::test]
async fn a_read_by_part_of_the_key_returns_every_matching_row() {
    let db = open().await;
    seed(&db, "cck_read").await;
    for (predicate, want) in [
        (
            "region = 'eu'",
            &["eu\t1\t10", "eu\t2\t20", "eu\t3\t30"][..],
        ),
        ("id = 1", &["eu\t1\t10", "us\t1\t11"][..]),
        ("region = 'us' AND id = 2", &["us\t2\t21"][..]),
        ("id = 2 AND region = 'eu'", &["eu\t2\t20"][..]),
    ] {
        let sql =
            format!("SELECT region, id, x FROM cck_read WHERE {predicate} ORDER BY region, id");
        let got: Vec<String> = db
            .execute_sql(&sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
            .rows
            .iter()
            .map(|row| row.iter().map(text).collect::<Vec<_>>().join("\t"))
            .collect();
        assert_eq!(got, texts(want), "{sql}");
    }
}
