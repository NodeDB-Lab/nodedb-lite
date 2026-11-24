// SPDX-License-Identifier: Apache-2.0

//! SQL writes to a bitemporal document collection honour the valid interval
//! the statement names. Each row's history version and its outbound delta
//! take the row's resolved interval.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
    db
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// The `(id, v)` rows valid at `at`, sorted by id.
async fn valid_at(db: &NodeDbLite<PagedbStorageMem>, at: i64) -> Vec<(String, Value)> {
    let result = sql(db, &format!("SELECT id, v FROM docs AS OF VALID TIME {at}")).await;
    let id = result
        .columns
        .iter()
        .position(|c| c == "id")
        .expect("id column");
    let v = result
        .columns
        .iter()
        .position(|c| c == "v")
        .expect("v column");
    let mut rows: Vec<(String, Value)> = result
        .rows
        .iter()
        .map(|row| match &row[id] {
            Value::String(id) => (id.clone(), row[v].clone()),
            other => panic!("id is not a string: {other:?}"),
        })
        .collect();
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    rows
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

/// The bounds each pending delta of row `id` names, in queue order.
fn delta_bounds(db: &NodeDbLite<PagedbStorageMem>, id: &str) -> Vec<(Option<i64>, Option<i64>)> {
    db.pending_crdt_deltas()
        .expect("deltas")
        .into_iter()
        .filter(|delta| delta.collection == "docs" && delta.document_id == id)
        .map(|delta| (delta.valid_from_ms, delta.valid_until_ms))
        .collect()
}

#[tokio::test]
async fn an_insert_stores_the_interval_it_names() {
    let db = open().await;
    sql(
        &db,
        "INSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'one', 100, 200)",
    )
    .await;
    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("one"))]);
    assert!(valid_at(&db, 250).await.is_empty());
    assert!(valid_at(&db, 50).await.is_empty());
    assert_eq!(delta_bounds(&db, "d1"), vec![(Some(100), Some(200))]);
}

#[tokio::test]
async fn a_multi_row_insert_gives_each_row_and_delta_its_own_interval() {
    let db = open().await;
    sql(
        &db,
        "INSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES \
         ('a', 'first', 100, 200), ('b', 'second', 300, 400)",
    )
    .await;
    assert_eq!(valid_at(&db, 150).await, vec![("a".into(), text("first"))]);
    assert_eq!(valid_at(&db, 350).await, vec![("b".into(), text("second"))]);
    assert!(valid_at(&db, 250).await.is_empty());
    assert_eq!(delta_bounds(&db, "a"), vec![(Some(100), Some(200))]);
    assert_eq!(delta_bounds(&db, "b"), vec![(Some(300), Some(400))]);
}

#[tokio::test]
async fn an_insert_without_the_columns_stores_all_time() {
    let db = open().await;
    sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'one')").await;
    assert_eq!(valid_at(&db, 0).await.len(), 1);
    assert_eq!(valid_at(&db, 4_000_000_000_000).await.len(), 1);
    assert_eq!(delta_bounds(&db, "d1"), vec![(None, None)]);
}

#[tokio::test]
async fn an_update_keeps_the_interval_unless_it_names_a_bound() {
    let db = open().await;
    sql(
        &db,
        "INSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'one', 100, 200)",
    )
    .await;
    sql(&db, "UPDATE docs SET v = 'two' WHERE id = 'd1'").await;
    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("two"))]);
    assert!(
        valid_at(&db, 250).await.is_empty(),
        "an update without the columns keeps the interval"
    );

    sql(&db, "UPDATE docs SET _ts_valid_until = 300 WHERE id = 'd1'").await;
    assert_eq!(valid_at(&db, 250).await, vec![("d1".into(), text("two"))]);
    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("two"))]);
    assert!(valid_at(&db, 300).await.is_empty(), "the end is exclusive");
    assert!(valid_at(&db, 50).await.is_empty(), "the start stays at 100");

    sql(
        &db,
        "UPDATE docs SET v = 'three', _ts_valid_until = 400 WHERE id = 'd1'",
    )
    .await;
    assert_eq!(valid_at(&db, 350).await, vec![("d1".into(), text("three"))]);
    let bounds = delta_bounds(&db, "d1");
    assert_eq!(bounds.first(), Some(&(Some(100), Some(200))));
    assert!(
        bounds.contains(&(None, None)),
        "an update without the columns names no interval: {bounds:?}"
    );
    assert_eq!(
        bounds.last(),
        Some(&(Some(100), Some(400))),
        "the delta names the resolved interval, start kept"
    );
}

#[tokio::test]
async fn an_update_that_empties_the_interval_is_refused() {
    let db = open().await;
    sql(
        &db,
        "INSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'one', 100, 200)",
    )
    .await;
    let err = db
        .execute_sql("UPDATE docs SET _ts_valid_until = 50 WHERE id = 'd1'", &[])
        .await
        .expect_err("an empty interval");
    assert!(err.to_string().contains("empty interval"), "{err}");
    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("one"))]);
}

#[tokio::test]
async fn an_upsert_stores_the_interval_it_names() {
    let db = open().await;
    sql(
        &db,
        "UPSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'one', 100, 200)",
    )
    .await;
    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("one"))]);
    assert!(valid_at(&db, 250).await.is_empty());

    // A merge onto a stored key replaces the interval with the row's.
    sql(
        &db,
        "UPSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'two', 500, 600)",
    )
    .await;
    assert_eq!(valid_at(&db, 550).await, vec![("d1".into(), text("two"))]);
    assert!(valid_at(&db, 150).await.is_empty());

    // A merge that names no interval keeps the stored one.
    sql(&db, "UPSERT INTO docs (id, v) VALUES ('d1', 'three')").await;
    assert_eq!(valid_at(&db, 550).await, vec![("d1".into(), text("three"))]);
    assert!(valid_at(&db, 650).await.is_empty());
    assert_eq!(
        delta_bounds(&db, "d1"),
        vec![(Some(100), Some(200)), (Some(500), Some(600)), (None, None)]
    );
}

#[tokio::test]
async fn on_conflict_with_only_valid_time_columns_is_refused() {
    let db = open().await;
    sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'one')").await;
    let err = db
        .execute_sql(
            "INSERT INTO docs (id, v) VALUES ('d1', 'two') \
             ON CONFLICT (id) DO UPDATE SET _ts_valid_until = 300",
            &[],
        )
        .await
        .expect_err("a valid-time-only conflict clause");
    assert!(err.to_string().contains("ON CONFLICT DO UPDATE"), "{err}");
    assert_eq!(valid_at(&db, 400).await, vec![("d1".into(), text("one"))]);
}

#[tokio::test]
async fn on_conflict_with_fields_and_valid_time_applies_both() {
    let db = open().await;
    sql(
        &db,
        "INSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'one', 100, 200)",
    )
    .await;
    sql(
        &db,
        "INSERT INTO docs (id, v) VALUES ('d1', 'two') \
         ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v, _ts_valid_until = 300",
    )
    .await;
    assert_eq!(valid_at(&db, 250).await, vec![("d1".into(), text("two"))]);
    assert!(valid_at(&db, 50).await.is_empty(), "the start stays at 100");
}

#[tokio::test]
async fn a_collection_without_bitemporal_refuses_the_columns() {
    let db = open().await;
    sql(&db, "CREATE COLLECTION plain").await;
    sql(&db, "INSERT INTO plain (id, v) VALUES ('p1', 'one')").await;
    for query in [
        "INSERT INTO plain (id, v, _ts_valid_from) VALUES ('p2', 'two', 100)",
        "UPSERT INTO plain (id, v, _ts_valid_from) VALUES ('p1', 'two', 100)",
        "UPDATE plain SET _ts_valid_until = 300 WHERE id = 'p1'",
    ] {
        let err = db
            .execute_sql(query, &[])
            .await
            .expect_err("a plain collection keeps no valid time");
        assert!(err.to_string().contains("bitemporal"), "{query}: {err}");
    }
}
