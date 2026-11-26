// SPDX-License-Identifier: Apache-2.0
//! The document, vector, text and graph calls of a `Transaction`. Each
//! write stages in the block. Each read sees the block's own writes. The
//! block's COMMIT publishes them, and its ROLLBACK drops them.

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::TxnStatus;
use nodedb_types::document::Document;
use nodedb_types::graph::Direction;
use nodedb_types::id::NodeId;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use super::support::{open_mem, sqlstate};

fn doc(id: &str, body: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("body", Value::String(body.into()));
    doc
}

fn node(name: &str) -> NodeId {
    NodeId::from_validated(name.to_owned())
}

#[tokio::test]
async fn document_calls_stage_and_read_own_writes() {
    let db = open_mem().await;
    db.document_put("notes", doc("a", "first"))
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.document_put("notes", doc("b", "second"))
        .await
        .expect("put");
    tx.document_delete("notes", "a").await.expect("delete");
    assert!(tx.document_get("notes", "a").await.expect("get").is_none());
    let own = tx
        .document_get("notes", "b")
        .await
        .expect("get")
        .expect("own row");
    assert_eq!(own.get("body"), Some(&Value::String("second".into())));
    assert!(db.document_get("notes", "b").await.expect("get").is_none());
    assert!(db.document_get("notes", "a").await.expect("get").is_some());
    tx.commit().await.expect("commit");
    assert!(db.document_get("notes", "a").await.expect("get").is_none());
    assert!(db.document_get("notes", "b").await.expect("get").is_some());
}

#[tokio::test]
async fn document_calls_roll_back() {
    let db = open_mem().await;
    db.document_put("notes", doc("a", "first"))
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.document_put("notes", doc("b", "second"))
        .await
        .expect("put");
    tx.document_delete("notes", "a").await.expect("delete");
    tx.rollback().await.expect("rollback");
    assert!(db.document_get("notes", "a").await.expect("get").is_some());
    assert!(db.document_get("notes", "b").await.expect("get").is_none());
}

#[tokio::test]
async fn vector_calls_stage_and_search_own_vectors() {
    let db = open_mem().await;
    db.vector_insert("vecs", "v1", &[1.0, 0.0], None)
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.vector_insert("vecs", "v2", &[0.0, 1.0], None)
        .await
        .expect("insert");
    tx.vector_delete("vecs", "v1").await.expect("delete");
    let hits = tx
        .vector_search("vecs", &[0.0, 1.0], 5, None, None)
        .await
        .expect("search");
    let ids: Vec<&str> = hits.iter().map(|hit| hit.id.as_str()).collect();
    assert_eq!(ids, ["v2"]);
    let live = db
        .vector_search("vecs", &[0.0, 1.0], 5, None, None)
        .await
        .expect("search");
    assert_eq!(live.len(), 1);
    assert_eq!(live[0].id, "v1");
    tx.commit().await.expect("commit");
    let after = db
        .vector_search("vecs", &[0.0, 1.0], 5, None, None)
        .await
        .expect("search");
    let ids: Vec<&str> = after.iter().map(|hit| hit.id.as_str()).collect();
    assert_eq!(ids, ["v2"]);
}

#[tokio::test]
async fn a_put_with_a_vector_rolls_back_whole() {
    let db = open_mem().await;
    db.vector_insert("vecs", "v1", &[1.0, 0.0], None)
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.document_put_with_vector("vecs", doc("v2", "text"), "vecs", "v2", &[0.0, 1.0])
        .await
        .expect("put");
    assert!(tx.document_get("vecs", "v2").await.expect("get").is_some());
    tx.rollback().await.expect("rollback");
    assert!(db.document_get("vecs", "v2").await.expect("get").is_none());
    let live = db
        .vector_search("vecs", &[0.0, 1.0], 5, None, None)
        .await
        .expect("search");
    assert_eq!(live.len(), 1);
}

#[tokio::test]
async fn text_search_finds_own_text() {
    let db = open_mem().await;
    db.document_put("notes", doc("a", "alpha words"))
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.document_put("notes", doc("b", "zebra stripes"))
        .await
        .expect("put");
    let own = tx
        .text_search(
            "notes",
            "body",
            "zebra",
            5,
            TextSearchParams::default(),
            None,
        )
        .await
        .expect("search");
    assert_eq!(own.len(), 1);
    assert_eq!(own[0].id, "b");
    let live = db
        .text_search(
            "notes",
            "body",
            "zebra",
            5,
            TextSearchParams::default(),
            None,
        )
        .await
        .expect("search");
    assert!(live.is_empty());
    tx.rollback().await.expect("rollback");
}

#[tokio::test]
async fn graph_calls_stage_and_traverse_own_edges() {
    let db = open_mem().await;
    db.graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.graph_insert_edge("g", &node("b"), &node("c"), "E", None)
        .await
        .expect("insert");
    let walk = tx
        .graph_traverse("g", &node("a"), 2, Direction::Out, None)
        .await
        .expect("traverse");
    assert_eq!(walk.edges.len(), 2);
    let live = db
        .graph_traverse("g", &node("a"), 2, Direction::Out, None)
        .await
        .expect("traverse");
    assert_eq!(live.edges.len(), 1);
    tx.commit().await.expect("commit");
    let after = db
        .graph_traverse("g", &node("a"), 2, Direction::Out, None)
        .await
        .expect("traverse");
    assert_eq!(after.edges.len(), 2);
}

#[tokio::test]
async fn graph_calls_roll_back() {
    let db = open_mem().await;
    let seeded = db
        .graph_insert_edge("g", &node("a"), &node("b"), "E", None)
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.graph_delete_edge("g", &seeded).await.expect("delete");
    tx.graph_insert_edge("g", &node("a"), &node("c"), "E", None)
        .await
        .expect("insert");
    let walk = tx
        .graph_traverse("g", &node("a"), 1, Direction::Out, None)
        .await
        .expect("traverse");
    assert_eq!(walk.edges.len(), 1);
    tx.rollback().await.expect("rollback");
    let live = db
        .graph_traverse("g", &node("a"), 1, Direction::Out, None)
        .await
        .expect("traverse");
    assert_eq!(live.edges.len(), 1);
    assert_eq!(live.edges[0].to, node("b"));
}

#[tokio::test]
async fn a_failed_call_aborts_the_block() {
    let db = open_mem().await;
    db.vector_insert("vecs", "v1", &[1.0, 0.0], None)
        .await
        .expect("seed");
    let mut tx = db.begin();
    tx.document_put("notes", doc("a", "x")).await.expect("put");
    // A vector of another width fails, and the block aborts.
    tx.vector_insert("vecs", "v2", &[1.0, 0.0, 0.0], None)
        .await
        .expect_err("width mismatch");
    assert_eq!(tx.status(), TxnStatus::Failed);
    let error = tx
        .document_get("notes", "a")
        .await
        .expect_err("an aborted block refuses calls");
    assert_eq!(sqlstate(&error), "25P02");
    tx.rollback().await.expect("rollback");
    assert!(db.document_get("notes", "a").await.expect("get").is_none());
}
