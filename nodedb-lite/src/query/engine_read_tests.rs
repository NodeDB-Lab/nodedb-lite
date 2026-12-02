// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_client::NodeDb;

use super::*;
use crate::{NodeDbLite, PagedbStorageMem};

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for sql in [
        "CREATE COLLECTION raw (key TEXT PRIMARY KEY, value TEXT) WITH (engine='kv')",
        "CREATE COLLECTION items (key TEXT PRIMARY KEY, n INT, label TEXT) \
         WITH (engine='kv')",
        "INSERT INTO raw (key, value) VALUES ('a', 'alpha')",
        "INSERT INTO raw (key, value) VALUES ('b', 'beta')",
        "INSERT INTO raw (key, value) VALUES ('c', 'gamma')",
        "INSERT INTO items (key, n, label) VALUES ('i1', 1, 'one')",
        "INSERT INTO items (key, n, label) VALUES ('i2', 2, 'two')",
        "INSERT INTO items (key, n, label) VALUES ('i3', 3, 'three')",
    ] {
        db.execute_sql(sql, &[])
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    db
}

async fn query(db: &NodeDbLite<PagedbStorageMem>, sql: &str) -> QueryResult {
    db.execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn text(v: &str) -> Value {
    Value::String(v.to_owned())
}

#[tokio::test]
async fn a_point_get_returns_the_raw_row() {
    let db = open_db().await;
    let r = query(&db, "SELECT * FROM raw WHERE key = 'b'").await;
    assert_eq!(r.columns, vec!["key", "value"]);
    assert_eq!(r.rows, vec![vec![text("b"), text("beta")]]);

    let r = query(&db, "SELECT value FROM raw WHERE key = 'b'").await;
    assert_eq!(r.columns, vec!["value"]);
    assert_eq!(r.rows, vec![vec![text("beta")]]);

    let r = query(&db, "SELECT * FROM raw WHERE key = 'missing'").await;
    assert!(r.rows.is_empty());
}

#[tokio::test]
async fn an_in_list_returns_each_named_key() {
    let db = open_db().await;
    let r = query(
        &db,
        "SELECT key FROM raw WHERE key IN ('a', 'c') ORDER BY key",
    )
    .await;
    assert_eq!(r.rows, vec![vec![text("a")], vec![text("c")]]);
}

/// An `IN` list reaches the scan as an expression predicate. It must
/// filter a document scan too, with an ORDER BY alongside.
#[tokio::test]
async fn an_in_list_with_order_by_filters_a_document_scan() {
    let db = open_db().await;
    for sql in [
        "CREATE COLLECTION docs",
        "INSERT INTO docs (id, name) VALUES ('d1', 'a')",
        "INSERT INTO docs (id, name) VALUES ('d2', 'b')",
        "INSERT INTO docs (id, name) VALUES ('d3', 'c')",
    ] {
        query(&db, sql).await;
    }
    let r = query(
        &db,
        "SELECT id FROM docs WHERE name IN ('a', 'c') ORDER BY id",
    )
    .await;
    assert_eq!(r.rows, vec![vec![text("d1")], vec![text("d3")]]);

    let r = query(
        &db,
        "SELECT id FROM docs WHERE name NOT IN ('a', 'c') ORDER BY id",
    )
    .await;
    assert_eq!(r.rows, vec![vec![text("d2")]]);
}

/// A `LIKE` inside a larger predicate and an `ARRAY[...]` with a column
/// element both evaluate per row, as on Origin.
#[tokio::test]
async fn like_and_array_inside_expression_predicates() {
    let db = open_db().await;
    query(&db, "CREATE COLLECTION people").await;
    for (id, name, n) in [
        ("a1", "Alice", 1),
        ("a2", "amy", 3),
        ("b1", "bob", 9),
        ("c1", "Carl", 2),
    ] {
        query(
            &db,
            &format!("INSERT INTO people (id, name, n) VALUES ('{id}', '{name}', {n})"),
        )
        .await;
    }
    let ids =
        |r: QueryResult| -> Vec<Value> { r.rows.into_iter().map(|row| row[0].clone()).collect() };

    let r = query(
        &db,
        "SELECT id FROM people WHERE lower(name) LIKE 'a%' OR n > 5 ORDER BY id",
    )
    .await;
    assert_eq!(ids(r), vec![text("a1"), text("a2"), text("b1")]);

    let r = query(
        &db,
        "SELECT id FROM people WHERE lower(name) NOT LIKE 'a%' AND n < 5 ORDER BY id",
    )
    .await;
    assert_eq!(ids(r), vec![text("c1")]);

    let r = query(
        &db,
        "SELECT id FROM people WHERE name ILIKE 'A%' OR n > 100 ORDER BY id",
    )
    .await;
    assert_eq!(ids(r), vec![text("a1"), text("a2")]);

    let r = query(
        &db,
        "SELECT id FROM people WHERE array_contains(ARRAY[n, 100], 9) ORDER BY id",
    )
    .await;
    assert_eq!(ids(r), vec![text("b1")]);
}

#[tokio::test]
async fn a_scan_filters_projects_orders_and_limits_typed_rows() {
    let db = open_db().await;
    let r = query(
        &db,
        "SELECT key, n FROM items WHERE n > 1 ORDER BY n DESC LIMIT 1",
    )
    .await;
    assert_eq!(r.columns, vec!["key", "n"]);
    assert_eq!(r.rows, vec![vec![text("i3"), Value::Integer(3)]]);

    let r = query(&db, "SELECT label FROM items ORDER BY key LIMIT 2 OFFSET 1").await;
    assert_eq!(r.rows, vec![vec![text("two")], vec![text("three")]]);
}

#[tokio::test]
async fn a_count_aggregates_the_live_rows() {
    let db = open_db().await;
    let r = query(&db, "SELECT COUNT(*) FROM items WHERE n >= 2").await;
    assert_eq!(r.rows.len(), 1);
    assert_eq!(r.rows[0][0], Value::Integer(2));
}

#[tokio::test]
async fn an_expired_row_is_not_returned() {
    let db = open_db().await;
    db.kv_put_with_ttl("raw", "short", b"soon gone", 1)
        .await
        .expect("put with ttl");
    tokio::time::sleep(std::time::Duration::from_millis(5)).await;

    let r = query(&db, "SELECT key FROM raw ORDER BY key").await;
    assert_eq!(
        r.rows,
        vec![vec![text("a")], vec![text("b")], vec![text("c")]]
    );
    let r = query(&db, "SELECT * FROM raw WHERE key = 'short'").await;
    assert!(r.rows.is_empty());
}

#[tokio::test]
async fn a_public_api_write_is_visible_to_sql() {
    let db = open_db().await;
    db.kv_put("raw", "d", b"delta").await.expect("put");
    let r = query(&db, "SELECT value FROM raw WHERE key = 'd'").await;
    assert_eq!(r.rows, vec![vec![text("delta")]]);
}
