// SPDX-License-Identifier: Apache-2.0
//! A write outside an open block, from the task that drives the block.
//!
//! The block holds the write lock until it ends. The same task refuses such
//! a write at once. Another task waits for the block, then runs.

use std::sync::Arc;
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::value::Value;

use super::support::{open_mem, published_ids, run, seed, sql, sqlstate};

const REFUSAL: &str =
    "a write outside the open transaction cannot run while it holds the write lock";

#[tokio::test]
async fn the_driving_task_is_refused_a_write_outside_the_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    // Before its first write the block holds no lock, so the write runs.
    sql(&db, "INSERT INTO docs (id, n) VALUES ('early', 0)").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;

    let error = db
        .execute_sql("INSERT INTO docs (id, n) VALUES ('d', 4)", &[])
        .await
        .expect_err("a plain SQL write from the driving task is refused");
    assert!(error.to_string().contains(REFUSAL), "{error}");

    let mut doc = Document::new("e");
    doc.set("n", Value::Integer(5));
    let error = db
        .document_put("docs", doc)
        .await
        .expect_err("a document write from the driving task is refused");
    assert!(error.to_string().contains(REFUSAL), "{error}");

    // The session's own statements carry the lock and still run.
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('f', 6)").await;
    run(&mut session, "COMMIT").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c", "early", "f"]);

    // With the block ended, the same task writes again.
    sql(&db, "INSERT INTO docs (id, n) VALUES ('g', 7)").await;
    assert_eq!(published_ids(&db).await, ["a", "b", "c", "early", "f", "g"]);
}

#[tokio::test]
async fn the_driving_task_is_refused_a_compaction_inside_the_block() {
    let db = open_mem().await;
    seed(&db).await;
    let mut session = db.session();
    run(&mut session, "BEGIN").await;
    run(&mut session, "INSERT INTO docs (id, n) VALUES ('c', 3)").await;
    let error = db
        .compact()
        .await
        .expect_err("a compaction from the driving task would wait for the block");
    assert!(error.to_string().contains(REFUSAL), "{error}");
    assert_eq!(sqlstate(&error), "25000");
    run(&mut session, "COMMIT").await;
    db.compact().await.expect("compact after the block ends");
}

#[tokio::test]
async fn a_second_block_on_the_driving_task_is_refused() {
    let db = open_mem().await;
    seed(&db).await;
    let mut first = db.begin();
    first
        .execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
        .await
        .expect("first block writes");
    let mut second = db.begin();
    let error = second
        .execute_sql("INSERT INTO docs (id, n) VALUES ('d', 4)", &[])
        .await
        .expect_err("a second block on the same task would wait for the first");
    assert_eq!(sqlstate(&error), "25000");
    drop(second);
    first.commit().await.expect("commit");
    assert_eq!(published_ids(&db).await, ["a", "b", "c"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_task_waits_for_the_block_then_runs() {
    let db = open_mem().await;
    seed(&db).await;
    let mut tx = db.begin();
    tx.execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
        .await
        .expect("block write");

    let writer = Arc::clone(&db);
    let waiting = tokio::spawn(async move {
        writer
            .execute_sql("INSERT INTO docs (id, n) VALUES ('d', 4)", &[])
            .await
            .map(drop)
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !waiting.is_finished(),
        "a writer in another task queues behind the open block"
    );
    assert_eq!(published_ids(&db).await, ["a", "b"]);

    tx.commit().await.expect("commit");
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the queued writer runs after COMMIT")
        .expect("writer task")
        .expect("queued write");
    assert_eq!(published_ids(&db).await, ["a", "b", "c", "d"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn another_task_runs_after_rollback() {
    let db = open_mem().await;
    seed(&db).await;
    let mut tx = db.begin();
    tx.execute_sql("INSERT INTO docs (id, n) VALUES ('c', 3)", &[])
        .await
        .expect("block write");
    let writer = Arc::clone(&db);
    let waiting = tokio::spawn(async move {
        let mut doc = Document::new("d");
        doc.set("n", Value::Integer(4));
        writer.document_put("docs", doc).await
    });
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!waiting.is_finished());
    tx.rollback().await.expect("rollback");
    tokio::time::timeout(Duration::from_secs(10), waiting)
        .await
        .expect("the queued writer runs after ROLLBACK")
        .expect("writer task")
        .expect("queued write");
    assert_eq!(published_ids(&db).await, ["a", "b", "d"]);
}
