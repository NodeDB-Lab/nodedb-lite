// SPDX-License-Identifier: Apache-2.0

//! A write that moves a row's valid interval and changes no field.
//!
//! Loro skips a value that is already set, so such a write stages no Loro
//! operation. The row gets an interval-only pending delta instead: no bytes,
//! the resolved bounds, and the interval-only flag. A rejected delta rolls
//! the row back to the interval of its history version before the delta.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::engine::crdt::engine::PendingDelta;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::document::Document;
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

/// The pending deltas of row `id` of `docs`, in queue order.
fn deltas(db: &NodeDbLite<PagedbStorageMem>, id: &str) -> Vec<PendingDelta> {
    db.pending_crdt_deltas()
        .expect("deltas")
        .into_iter()
        .filter(|delta| delta.collection == "docs" && delta.document_id == id)
        .collect()
}

/// Insert `d1` with `v = 'one'`, valid over `[100, 200)`.
async fn insert_d1(db: &NodeDbLite<PagedbStorageMem>) {
    sql(
        db,
        "INSERT INTO docs (id, v, _ts_valid_from, _ts_valid_until) VALUES ('d1', 'one', 100, 200)",
    )
    .await;
}

#[tokio::test]
async fn an_update_of_the_interval_alone_queues_one_interval_only_delta() {
    let db = open().await;
    insert_d1(&db).await;
    assert_eq!(deltas(&db, "d1").len(), 1);

    sql(&db, "UPDATE docs SET _ts_valid_until = 300 WHERE id = 'd1'").await;

    let queued = deltas(&db, "d1");
    assert_eq!(queued.len(), 2, "{queued:?}");
    let interval_only: Vec<&PendingDelta> = queued.iter().filter(|d| d.interval_only).collect();
    assert_eq!(interval_only.len(), 1, "{queued:?}");
    let delta = interval_only[0];
    assert!(delta.delta_bytes.is_empty());
    assert_eq!(
        (delta.valid_from_ms, delta.valid_until_ms),
        (Some(100), Some(300)),
        "the delta names the resolved interval, start kept"
    );
    assert_eq!(valid_at(&db, 250).await, vec![("d1".into(), text("one"))]);
}

#[tokio::test]
async fn a_native_put_of_the_same_body_with_new_bounds_queues_one_interval_only_delta() {
    let db = open().await;
    let mut doc = Document::new("d1");
    doc.set("v", text("one"));
    db.document_put_with_valid_time("docs", doc.clone(), Some(100), Some(200))
        .await
        .expect("first put");
    assert_eq!(deltas(&db, "d1").len(), 1);

    db.document_put_with_valid_time("docs", doc, Some(100), Some(300))
        .await
        .expect("same-body put");

    let queued = deltas(&db, "d1");
    let interval_only: Vec<&PendingDelta> = queued.iter().filter(|d| d.interval_only).collect();
    assert_eq!(interval_only.len(), 1, "{queued:?}");
    assert!(interval_only[0].delta_bytes.is_empty());
    assert_eq!(
        (
            interval_only[0].valid_from_ms,
            interval_only[0].valid_until_ms
        ),
        (Some(100), Some(300))
    );
}

#[tokio::test]
async fn a_rejected_interval_only_delta_restores_the_prior_interval() {
    let db = open().await;
    insert_d1(&db).await;
    sql(&db, "UPDATE docs SET _ts_valid_until = 300 WHERE id = 'd1'").await;
    let rejected = deltas(&db, "d1")
        .into_iter()
        .find(|d| d.interval_only)
        .expect("an interval-only delta");
    assert_eq!(valid_at(&db, 250).await, vec![("d1".into(), text("one"))]);

    db.reject_delta(rejected.mutation_id).await.expect("reject");

    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("one"))]);
    assert!(
        valid_at(&db, 250).await.is_empty(),
        "the rollback restores [100, 200)"
    );
    assert!(
        deltas(&db, "d1").iter().all(|d| !d.interval_only),
        "the rejected delta leaves the queue"
    );
}

#[tokio::test]
async fn a_rejected_field_delta_restores_the_rows_interval() {
    let db = open().await;
    insert_d1(&db).await;
    sql(&db, "UPDATE docs SET v = 'two' WHERE id = 'd1'").await;
    let rejected = deltas(&db, "d1").last().cloned().expect("the update delta");
    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("two"))]);

    db.reject_delta(rejected.mutation_id).await.expect("reject");

    assert_eq!(valid_at(&db, 150).await, vec![("d1".into(), text("one"))]);
    assert!(
        valid_at(&db, 250).await.is_empty(),
        "the restored row keeps [100, 200), not all time"
    );
    assert!(valid_at(&db, 50).await.is_empty());
}
