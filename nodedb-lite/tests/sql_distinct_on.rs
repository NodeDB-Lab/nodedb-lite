// SPDX-License-Identifier: Apache-2.0

//! `DISTINCT ON` keeps the first row of each group, and no working key
//! reaches the client.
//!
//! The planner numbers each group's rows under a working key that starts
//! with two NULs. Every tail keeps it, and the response hides it. DISTINCT
//! and set operations leave it out of a row's identity.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION users",
        "CREATE COLLECTION orders",
        "INSERT INTO users (id, name) VALUES ('u1', 'ana'), ('u2', 'bo')",
        "INSERT INTO orders (id, cust_id, amount) VALUES \
         ('o1', 'u1', 10), ('o2', 'u1', 30), ('o3', 'u1', 20), ('o4', 'u2', 5)",
        "CREATE COLLECTION items (id TEXT NOT NULL PRIMARY KEY, zeta BIGINT, \
         alpha TEXT, mid BIGINT) WITH storage = 'strict'",
        "INSERT INTO items (id, zeta, alpha, mid) VALUES \
         ('i1', 1, 'x', 7), ('i2', 3, 'x', 8), ('i3', 2, 'y', 9)",
    ] {
        sql(&db, statement).await;
    }
    db
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// The position of `column`, bare or qualified.
fn position(result: &QueryResult, column: &str) -> usize {
    let qualified = format!(".{column}");
    result
        .columns
        .iter()
        .position(|c| c == column || c.ends_with(&qualified))
        .unwrap_or_else(|| panic!("column {column} missing from {:?}", result.columns))
}

/// Each row's `(key, amount)` pair, in row order.
fn pairs(result: &QueryResult, key: &str, amount: &str) -> Vec<(String, i64)> {
    let (k, a) = (position(result, key), position(result, amount));
    result
        .rows
        .iter()
        .map(|row| match (&row[k], &row[a]) {
            (Value::String(key), Value::Integer(amount)) => (key.clone(), *amount),
            other => panic!("unexpected row values {other:?}"),
        })
        .collect()
}

fn assert_no_working_column(result: &QueryResult) {
    assert!(
        !result.columns.iter().any(|c| c.contains("\0\0")),
        "a working key reached the output: {:?}",
        result.columns
    );
    assert!(
        result
            .rows
            .iter()
            .all(|row| row.len() == result.columns.len()),
        "a row is wider than the columns: {result:?}"
    );
}

fn pair(key: &str, amount: i64) -> (String, i64) {
    (key.to_string(), amount)
}

#[tokio::test]
async fn distinct_on_over_a_scan_keeps_the_first_row_per_group() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT DISTINCT ON (cust_id) cust_id, amount FROM orders \
         ORDER BY cust_id, amount DESC",
    )
    .await;
    assert_no_working_column(&result);
    assert_eq!(result.columns, ["cust_id", "amount"]);
    assert_eq!(
        pairs(&result, "cust_id", "amount"),
        [pair("u1", 30), pair("u2", 5)]
    );
}

#[tokio::test]
async fn distinct_on_star_over_a_scan_hides_the_working_key() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT DISTINCT ON (cust_id) * FROM orders ORDER BY cust_id, amount",
    )
    .await;
    assert_no_working_column(&result);
    assert_eq!(
        pairs(&result, "cust_id", "amount"),
        [pair("u1", 10), pair("u2", 5)]
    );
}

#[tokio::test]
async fn distinct_on_over_a_join_keeps_the_first_row_per_group() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT DISTINCT ON (u.id) u.name, o.amount FROM users u \
         JOIN orders o ON u.id = o.cust_id ORDER BY u.id, o.amount DESC",
    )
    .await;
    assert_no_working_column(&result);
    assert_eq!(
        pairs(&result, "name", "amount"),
        [pair("ana", 30), pair("bo", 5)]
    );
    let star = sql(
        &db,
        "SELECT DISTINCT ON (u.id) * FROM users u \
         JOIN orders o ON u.id = o.cust_id ORDER BY u.id, o.amount",
    )
    .await;
    assert_no_working_column(&star);
    assert_eq!(
        pairs(&star, "name", "amount"),
        [pair("ana", 10), pair("bo", 5)]
    );
}

#[tokio::test]
async fn distinct_on_over_a_lateral_keeps_the_first_row_per_group() {
    let db = open().await;
    // Each user's two largest amounts, then the smaller of the two.
    let result = sql(
        &db,
        "SELECT DISTINCT ON (u.id) u.name, x.amount FROM users u, LATERAL (\
             SELECT o.amount FROM orders o WHERE o.cust_id = u.id \
             ORDER BY o.amount DESC LIMIT 2\
         ) x ORDER BY u.id, x.amount",
    )
    .await;
    assert_no_working_column(&result);
    assert_eq!(
        pairs(&result, "name", "amount"),
        [pair("ana", 20), pair("bo", 5)]
    );
}

#[tokio::test]
async fn distinct_on_star_lists_the_declared_columns_in_order() {
    let db = open().await;
    let plain = sql(&db, "SELECT * FROM items").await;
    assert_eq!(plain.columns, ["id", "zeta", "alpha", "mid"]);
    let result = sql(
        &db,
        "SELECT DISTINCT ON (alpha) * FROM items ORDER BY alpha, zeta DESC",
    )
    .await;
    assert_eq!(result.columns, ["id", "zeta", "alpha", "mid"]);
    let ids: Vec<&Value> = result.rows.iter().map(|row| &row[0]).collect();
    assert_eq!(
        ids,
        [&Value::String("i2".into()), &Value::String("i3".into())]
    );
}

#[tokio::test]
async fn distinct_counts_rows_that_differ_only_in_a_working_key_as_equal() {
    let db = open().await;
    // The window numbers every row apart under a working key. The visible
    // rows repeat, so DISTINCT keeps one per `alpha` value.
    let result = sql(
        &db,
        "SELECT DISTINCT * FROM (SELECT alpha, \
         row_number() OVER (ORDER BY zeta) AS \"\0\0rank\" FROM items) d",
    )
    .await;
    assert_no_working_column(&result);
    assert_eq!(result.columns.len(), 1, "{:?}", result.columns);
    let mut alphas: Vec<String> = result
        .rows
        .iter()
        .map(|row| match &row[0] {
            Value::String(alpha) => alpha.clone(),
            other => panic!("alpha holds {other:?}"),
        })
        .collect();
    alphas.sort();
    assert_eq!(alphas, ["x", "y"]);
}

#[tokio::test]
async fn union_dedupes_rows_that_differ_only_in_a_working_key() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT * FROM (SELECT DISTINCT ON (cust_id) * FROM orders \
         ORDER BY cust_id, amount DESC) kept \
         UNION SELECT * FROM orders WHERE amount = 30",
    )
    .await;
    assert_no_working_column(&result);
    let mut kept = pairs(&result, "cust_id", "amount");
    kept.sort();
    assert_eq!(kept, [pair("u1", 30), pair("u2", 5)]);
    let all = sql(
        &db,
        "SELECT * FROM (SELECT DISTINCT ON (cust_id) * FROM orders \
         ORDER BY cust_id, amount DESC) kept \
         UNION ALL SELECT * FROM orders WHERE amount = 30",
    )
    .await;
    assert_no_working_column(&all);
    assert_eq!(all.rows.len(), 3);
}

/// One row per key, the first by ORDER BY, on a strict and a schemaless
/// collection alike. Plain DISTINCT over every column would keep three rows.
#[tokio::test]
async fn distinct_on_keeps_one_row_per_key_on_every_document_engine() {
    let db = open().await;
    sql(
        &db,
        "CREATE COLLECTION dos_strict (id TEXT PRIMARY KEY, k INT, v INT) \
         WITH (engine='document_strict')",
    )
    .await;
    sql(&db, "CREATE COLLECTION dos_loose").await;
    for table in ["dos_strict", "dos_loose"] {
        for (id, k, v) in [("r1", 1, 1), ("r2", 1, 2), ("r3", 2, 3)] {
            sql(
                &db,
                &format!("INSERT INTO {table} (id, k, v) VALUES ('{id}', {k}, {v})"),
            )
            .await;
        }
        let query = format!("SELECT DISTINCT ON (k) k, v FROM {table} ORDER BY k, v DESC");
        let result = sql(&db, &query).await;
        assert_no_working_column(&result);
        assert_eq!(
            result.rows,
            [
                vec![Value::Integer(1), Value::Integer(2)],
                vec![Value::Integer(2), Value::Integer(3)],
            ],
            "{query}"
        );
    }
}
