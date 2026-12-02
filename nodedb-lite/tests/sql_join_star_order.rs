// SPDX-License-Identifier: Apache-2.0

//! The column order a `*` over a join or a LATERAL join lists.
//!
//! Over closed collections a star lists each side's columns in declared
//! order, left side first. A LATERAL inner SELECT list of named entries
//! lists them in its own order. A `DISTINCT ON` tail over the same rows
//! lists the same columns. Over a schemaless side a star lists every key in
//! byte order.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

const ITEMS: [&str; 4] = ["i.id", "i.zeta", "i.alpha", "i.mid"];

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    for statement in [
        "CREATE COLLECTION items (id TEXT NOT NULL PRIMARY KEY, zeta BIGINT, \
         alpha TEXT, mid BIGINT) WITH storage = 'strict'",
        "INSERT INTO items (id, zeta, alpha, mid) VALUES \
         ('i1', 1, 'x', 7), ('i2', 3, 'x', 8), ('i3', 2, 'y', 9)",
        "CREATE COLLECTION tags (tid TEXT NOT NULL PRIMARY KEY, weight BIGINT, \
         item_id TEXT) WITH storage = 'strict'",
        "INSERT INTO tags (tid, weight, item_id) VALUES \
         ('t1', 5, 'i1'), ('t2', 9, 'i1'), ('t3', 1, 'i3')",
        "CREATE TIMESERIES COLLECTION metrics (time TIMESTAMP NOT NULL, \
         value BIGINT, host TEXT)",
        "INSERT INTO metrics (time, value, host) VALUES \
         ('2024-01-01 00:00:00', 4, 'i1'), ('2024-01-01 00:01:00', 6, 'i3')",
        "CREATE COLLECTION notes",
        "INSERT INTO notes (id, item_id, body) VALUES ('n1', 'i1', 'first')",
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

fn expected(left: &[&str], right: &[&str]) -> Vec<String> {
    left.iter().chain(right).map(|c| (*c).to_string()).collect()
}

#[tokio::test]
async fn a_join_star_lists_each_side_in_declared_order_left_first() {
    let db = open().await;
    let tags = ["t.tid", "t.weight", "t.item_id"];
    let plain = sql(&db, "SELECT * FROM items i JOIN tags t ON i.id = t.item_id").await;
    assert_eq!(plain.columns, expected(&ITEMS, &tags));
    assert_eq!(plain.rows.len(), 3);
    let swapped = sql(&db, "SELECT * FROM tags t JOIN items i ON i.id = t.item_id").await;
    assert_eq!(swapped.columns, expected(&tags, &ITEMS));
    let ranked = sql(
        &db,
        "SELECT DISTINCT ON (i.alpha) * FROM items i JOIN tags t ON i.id = t.item_id \
         ORDER BY i.alpha, t.weight",
    )
    .await;
    assert_eq!(ranked.columns, plain.columns);
    assert_eq!(ranked.rows.len(), 2);
}

#[tokio::test]
async fn a_left_join_star_keeps_an_unmatched_side_in_declared_order() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT * FROM items i LEFT JOIN tags t ON i.id = t.item_id AND t.weight > 100",
    )
    .await;
    assert_eq!(
        result.columns,
        expected(&ITEMS, &["t.tid", "t.weight", "t.item_id"])
    );
    assert_eq!(result.rows.len(), 3);
}

#[tokio::test]
async fn a_join_star_over_a_schemaless_side_lists_keys_in_byte_order() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT * FROM items i JOIN notes n ON i.id = n.item_id",
    )
    .await;
    let mut sorted = result.columns.clone();
    sorted.sort();
    assert_eq!(result.columns, sorted);
    assert!(
        result.columns.iter().any(|c| c == "n.body"),
        "{:?}",
        result.columns
    );
}

#[tokio::test]
async fn a_lateral_star_lists_the_outer_then_the_inner_list() {
    let db = open().await;
    let lateral = "FROM items i, LATERAL (SELECT t.weight, t.tid FROM tags t \
                   WHERE t.item_id = i.id ORDER BY t.weight DESC LIMIT 1) x";
    let plain = sql(&db, &format!("SELECT * {lateral}")).await;
    assert_eq!(plain.columns, expected(&ITEMS, &["x.weight", "x.tid"]));
    let ranked = sql(
        &db,
        &format!("SELECT DISTINCT ON (i.alpha) * {lateral} ORDER BY i.alpha, x.weight"),
    )
    .await;
    assert_eq!(ranked.columns, plain.columns);
}

#[tokio::test]
async fn a_lateral_star_over_a_whole_inner_row_lists_its_declared_order() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT * FROM items i, LATERAL (SELECT * FROM tags t \
         WHERE t.item_id = i.id ORDER BY t.weight DESC LIMIT 1) x",
    )
    .await;
    assert_eq!(
        result.columns,
        expected(&ITEMS, &["x.tid", "x.weight", "x.item_id"])
    );
}

#[tokio::test]
async fn a_timeseries_side_lists_its_declared_order() {
    let db = open().await;
    let metrics = ["m.time", "m.value", "m.host"];
    let result = sql(&db, "SELECT * FROM metrics m JOIN items i ON m.host = i.id").await;
    assert_eq!(result.columns, expected(&metrics, &ITEMS));
    assert_eq!(result.rows.len(), 2);
    let swapped = sql(&db, "SELECT * FROM items i JOIN metrics m ON m.host = i.id").await;
    assert_eq!(swapped.columns, expected(&ITEMS, &metrics));
}

#[tokio::test]
async fn an_unaliased_timeseries_side_is_qualified_by_its_collection() {
    let db = open().await;
    let result = sql(
        &db,
        "SELECT * FROM metrics JOIN items ON metrics.host = items.id \
         WHERE metrics.value > 0 ORDER BY metrics.value",
    )
    .await;
    assert_eq!(
        result.columns,
        [
            "metrics.time",
            "metrics.value",
            "metrics.host",
            "items.id",
            "items.zeta",
            "items.alpha",
            "items.mid",
        ]
    );
    let at = |name: &str| {
        result
            .columns
            .iter()
            .position(|c| c == name)
            .unwrap_or_else(|| panic!("{name} missing from {:?}", result.columns))
    };
    let (value, host, alpha) = (at("metrics.value"), at("metrics.host"), at("items.alpha"));
    let rows: Vec<(Value, Value, Value)> = result
        .rows
        .iter()
        .map(|row| (row[value].clone(), row[host].clone(), row[alpha].clone()))
        .collect();
    assert_eq!(
        rows,
        [
            (
                Value::Integer(4),
                Value::String("i1".into()),
                Value::String("x".into())
            ),
            (
                Value::Integer(6),
                Value::String("i3".into()),
                Value::String("y".into())
            ),
        ]
    );
    let named = sql(
        &db,
        "SELECT metrics.value, items.alpha FROM metrics JOIN items \
         ON metrics.host = items.id",
    )
    .await;
    assert_eq!(named.columns, ["metrics.value", "items.alpha"]);
    assert_eq!(named.rows.len(), 2);
}
