// SPDX-License-Identifier: Apache-2.0

//! Collections whose names start with `__` hold Lite's internal state, such
//! as the graph edge rows in `__edges__<collection>`. No caller reads or
//! writes one: the Rust API, SQL DML, SQL reads and DDL refuse the name with
//! `AUTHORIZATION_DENIED` (SQLSTATE `42501`), the class Origin gives a caller
//! that addresses its internal catalog. Graph edge writes and sync import
//! write those collections below that boundary and keep working.

use std::sync::Arc;

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::graph::Direction;
use nodedb_types::id::NodeId;
use nodedb_types::value::Value;

const GRAPH: &str = "g";
const EDGES: &str = "__edges__g";

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open_in_memory");
    NodeDbLite::open(storage).await.expect("NodeDbLite::open")
}

fn node(id: &str) -> NodeId {
    NodeId::try_new(id).expect("node id")
}

/// A graph `g` holding the one edge `a -[E]-> b`.
async fn open_graph() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let db = open_db().await;
    db.graph_insert_edge(GRAPH, &node("a"), &node("b"), "E", None)
        .await
        .expect("insert edge");
    db
}

async fn out_edges(db: &NodeDbLite<PagedbStorageMem>) -> usize {
    db.graph_traverse(GRAPH, &node("a"), 1, Direction::Out, None)
        .await
        .expect("traverse")
        .edges
        .len()
}

fn assert_reserved<T: std::fmt::Debug>(result: Result<T, NodeDbError>, collection: &str) {
    let error = result.expect_err("a reserved collection is refused");
    assert_eq!(error.code(), ErrorCode::AUTHORIZATION_DENIED, "{error}");
    let message = error.to_string();
    assert!(message.contains(collection), "{message}");
    assert!(message.contains("'__'"), "{message}");
}

#[tokio::test]
async fn document_put_on_a_reserved_collection_is_refused() {
    let db = open_graph().await;
    let mut doc = Document::new("forged");
    doc.set("src", Value::String("x".into()));
    doc.set("dst", Value::String("y".into()));
    doc.set("label", Value::String("E".into()));

    assert_reserved(db.document_put(EDGES, doc).await, EDGES);
    assert_reserved(db.document_delete(EDGES, "forged").await, EDGES);
    assert_reserved(db.kv_put("__kv", "k", b"v").await, "__kv");
    assert_eq!(out_edges(&db).await, 1);
}

#[tokio::test]
async fn sql_dml_on_a_reserved_collection_is_refused() {
    let db = open_graph().await;
    for sql in [
        "INSERT INTO __edges__g (id, src, dst, label) VALUES ('forged', 'x', 'y', 'E')",
        "UPDATE __edges__g SET label = 'F' WHERE src = 'a'",
        "DELETE FROM __edges__g WHERE src = 'a'",
    ] {
        assert_reserved(db.execute_sql(sql, &[]).await, EDGES);
    }
    assert_eq!(out_edges(&db).await, 1);
}

#[tokio::test]
async fn create_collection_with_a_reserved_name_is_refused() {
    let db = open_db().await;
    assert_reserved(
        db.execute_sql("CREATE COLLECTION __mine", &[]).await,
        "__mine",
    );
    assert_reserved(db.create_collection("__mine", &[]).await, "__mine");
    assert_reserved(
        db.execute_sql("DROP COLLECTION __edges__g", &[]).await,
        EDGES,
    );
    let names: Vec<String> = db
        .list_collections()
        .await
        .expect("list collections")
        .into_iter()
        .map(|meta| meta.name)
        .collect();
    assert!(!names.iter().any(|name| name == "__mine"), "{names:?}");

    db.execute_sql("CREATE COLLECTION mine", &[])
        .await
        .expect("a user name creates");
}

/// Origin refuses every access to its internal catalog, reads included.
/// Lite has no superuser, so a read of a reserved collection is refused too.
#[tokio::test]
async fn reads_of_a_reserved_collection_are_refused() {
    let db = open_graph().await;
    db.execute_sql("CREATE COLLECTION notes", &[])
        .await
        .expect("create notes");
    assert_reserved(db.execute_sql("SELECT * FROM __edges__g", &[]).await, EDGES);
    assert_reserved(
        db.execute_sql(
            "SELECT n.id FROM notes n JOIN __edges__g e ON e.src = n.id",
            &[],
        )
        .await,
        EDGES,
    );
    assert_reserved(db.document_get(EDGES, "any").await, EDGES);
    assert_reserved(db.kv_get("__kv", "k").await, "__kv");
}

#[tokio::test]
async fn graph_edge_apis_keep_working() {
    let db = open_graph().await;
    db.graph_insert_edge(GRAPH, &node("a"), &node("c"), "E", None)
        .await
        .expect("second edge");
    assert_eq!(out_edges(&db).await, 2);
    let edge = db
        .graph_insert_edge(GRAPH, &node("a"), &node("d"), "E", None)
        .await
        .expect("third edge");
    db.graph_delete_edge(GRAPH, &edge)
        .await
        .expect("delete edge");
    assert_eq!(out_edges(&db).await, 2);
}

#[tokio::test]
async fn sync_import_into_a_reserved_collection_keeps_working() {
    let source = open_graph().await;
    let target = open_db().await;
    let mut imported_edges = false;
    for delta in source.pending_crdt_deltas().expect("pending deltas") {
        let named = [nodedb_types::sync::wire::RowValidInterval {
            document_id: delta.document_id.clone(),
            valid_from_ms: delta.valid_from_ms.unwrap_or(i64::MIN),
            valid_until_ms: delta.valid_until_ms.unwrap_or(i64::MAX),
        }];
        imported_edges |= delta.collection == EDGES;
        target
            .import_remote_deltas(&delta.collection, &delta.delta_bytes, &named)
            .await
            .expect("import delta");
    }
    assert!(
        imported_edges,
        "the edge travels in its reserved collection"
    );
    assert_eq!(out_edges(&target).await, 1);
}
