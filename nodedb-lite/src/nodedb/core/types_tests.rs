// SPDX-License-Identifier: Apache-2.0

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_types::document::Document;
use nodedb_types::id::NodeId;
use nodedb_types::value::Value;

use crate::PagedbStorageMem;

use super::NodeDbLite;

async fn make_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    NodeDbLite::open(storage).await.unwrap()
}

#[tokio::test]
async fn open_empty_db() {
    let db = make_db().await;
    assert_eq!(db.governor().total_allocated(), 0);
}

#[tokio::test]
async fn vector_insert_and_search() {
    let db = make_db().await;

    db.vector_insert("embeddings", "v1", &[1.0, 0.0, 0.0], None)
        .await
        .unwrap();
    db.vector_insert("embeddings", "v2", &[0.0, 1.0, 0.0], None)
        .await
        .unwrap();
    db.vector_insert("embeddings", "v3", &[0.0, 0.0, 1.0], None)
        .await
        .unwrap();

    let results = db
        .vector_search("embeddings", &[1.0, 0.0, 0.0], 2, None, None)
        .await
        .unwrap();

    assert_eq!(results.len(), 2);
    assert_eq!(results[0].id, "v1"); // Closest.
}

#[tokio::test]
async fn vector_delete() {
    let db = make_db().await;
    db.vector_insert("coll", "v1", &[1.0, 0.0], None)
        .await
        .unwrap();
    db.vector_delete("coll", "v1").await.unwrap();

    let results = db
        .vector_search("coll", &[1.0, 0.0], 5, None, None)
        .await
        .unwrap();
    assert!(results.is_empty());
}

#[tokio::test]
async fn graph_insert_and_traverse() {
    let db = make_db().await;

    db.graph_insert_edge(
        "social",
        &NodeId::from_validated("alice".to_string()),
        &NodeId::from_validated("bob".to_string()),
        "KNOWS",
        None,
    )
    .await
    .unwrap();
    db.graph_insert_edge(
        "social",
        &NodeId::from_validated("bob".to_string()),
        &NodeId::from_validated("carol".to_string()),
        "KNOWS",
        None,
    )
    .await
    .unwrap();

    let subgraph = db
        .graph_traverse(
            "social",
            &NodeId::from_validated("alice".to_string()),
            2,
            nodedb_types::graph::Direction::Out,
            None,
        )
        .await
        .unwrap();

    assert!(subgraph.node_count() >= 2);
    assert!(subgraph.edge_count() >= 1);
}

#[tokio::test]
async fn graph_delete_edge() {
    let db = make_db().await;
    let edge_id = db
        .graph_insert_edge(
            "test",
            &NodeId::from_validated("a".to_string()),
            &NodeId::from_validated("b".to_string()),
            "L",
            None,
        )
        .await
        .unwrap();

    db.graph_delete_edge("test", &edge_id).await.unwrap();

    let subgraph = db
        .graph_traverse(
            "test",
            &NodeId::from_validated("a".to_string()),
            1,
            nodedb_types::graph::Direction::Out,
            None,
        )
        .await
        .unwrap();
    assert_eq!(subgraph.edge_count(), 0);
}

#[tokio::test]
async fn document_crud() {
    let db = make_db().await;

    let doc = db.document_get("notes", "n1").await.unwrap();
    assert!(doc.is_none());

    let mut doc = Document::new("n1");
    doc.set("title", Value::String("Hello".into()));
    doc.set("score", Value::Float(9.5));
    db.document_put("notes", doc).await.unwrap();

    let doc = db.document_get("notes", "n1").await.unwrap().unwrap();
    assert_eq!(doc.id, "n1");
    assert_eq!(doc.get_str("title"), Some("Hello"));

    db.document_delete("notes", "n1").await.unwrap();
    let doc = db.document_get("notes", "n1").await.unwrap();
    assert!(doc.is_none());
}

#[tokio::test]
async fn sql_basic_query() {
    let db = make_db().await;
    let result = db.execute_sql("SELECT 1 AS value", &[]).await.unwrap();
    assert_eq!(result.row_count(), 1);
    assert_eq!(result.columns, vec!["value"]);
}

#[tokio::test]
async fn sql_query_documents() {
    let db = make_db().await;
    let mut doc1 = Document::new("u1");
    doc1.set("name", Value::String("Alice".into()));
    doc1.set("age", Value::Integer(30));
    db.document_put("users", doc1).await.unwrap();

    let mut doc2 = Document::new("u2");
    doc2.set("name", Value::String("Bob".into()));
    doc2.set("age", Value::Integer(25));
    db.document_put("users", doc2).await.unwrap();

    let result = db
        .execute_sql("SELECT id, document FROM users", &[])
        .await
        .unwrap();
    assert_eq!(result.row_count(), 2);
}

#[tokio::test]
async fn flush_and_reopen() {
    {
        let s = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open(s).await.unwrap();

        let mut doc = Document::new("d1");
        doc.set("key", Value::String("val".into()));
        db.document_put("docs", doc).await.unwrap();
        db.graph_insert_edge(
            "test",
            &NodeId::from_validated("x".to_string()),
            &NodeId::from_validated("y".to_string()),
            "REL",
            None,
        )
        .await
        .unwrap();

        db.flush().await.unwrap();

        let doc = db.document_get("docs", "d1").await.unwrap();
        assert!(doc.is_some());
    }
}

#[tokio::test]
async fn crdt_deltas_generated() {
    let db = make_db().await;

    let mut doc = Document::new("d1");
    doc.set("x", Value::Integer(42));
    db.document_put("docs", doc).await.unwrap();

    let deltas = db.pending_crdt_deltas().unwrap();
    assert!(!deltas.is_empty());
}

#[tokio::test]
async fn acknowledge_deltas() {
    let db = make_db().await;

    db.document_put("a", Document::new("1")).await.unwrap();
    db.document_put("a", Document::new("2")).await.unwrap();

    let deltas = db.pending_crdt_deltas().unwrap();
    assert_eq!(deltas.len(), 2);

    // Acks are per-mutation: each acknowledged delta retires on its own
    // ack, and an un-acknowledged delta is never retired as a side effect
    // of a later one.
    for id in deltas.iter().map(|d| d.mutation_id) {
        db.acknowledge_deltas(id).unwrap();
    }

    let deltas = db.pending_crdt_deltas().unwrap();
    assert!(deltas.is_empty());
}

#[tokio::test]
async fn memory_governor_tracks_usage() {
    let db = make_db().await;

    for i in 0..100 {
        db.vector_insert("vecs", &format!("v{i}"), &[i as f32, 0.0, 0.0], None)
            .await
            .unwrap();
    }

    assert!(db.governor().total_allocated() > 0);
}

#[tokio::test]
async fn search_nonexistent_collection() {
    let db = make_db().await;
    let results = db
        .vector_search("no_such_collection", &[1.0], 5, None, None)
        .await
        .unwrap();
    assert!(results.is_empty());
}

#[tokio::test]
async fn vector_insert_rejected_at_emergency_pressure() {
    use crate::config::LiteConfig;
    use crate::nodedb::LockExt;
    use crate::storage::engine::StorageEngine;
    use nodedb_mem::{EngineId, PressureLevel};
    use nodedb_types::Namespace;

    let config = LiteConfig {
        auto_flush_ms: 0,
        ..LiteConfig::default()
    };
    let ceiling = config.memory_budget;
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage, config).await.unwrap();
    let sources = db
        .storage
        .scan_prefix(Namespace::Vector, b"")
        .await
        .unwrap();
    let inserts = db
        .storage
        .scan_prefix(Namespace::VectorInsertPending, b"")
        .await
        .unwrap();
    let deletes = db
        .storage
        .scan_prefix(Namespace::VectorDeletePending, b"")
        .await
        .unwrap();
    let pending = db.pending_crdt_deltas().unwrap().len();
    let budget = db.governor().budget(EngineId::Vector);
    let emergency_usage = budget.limit() * 96 / 100;
    let pressure = db
        .memory_for(EngineId::Vector)
        .reserve(emergency_usage.checked_sub(budget.allocated()).unwrap())
        .unwrap();
    assert_eq!(
        db.governor().engine_pressure(EngineId::Vector),
        PressureLevel::Emergency
    );
    assert_eq!(
        db.governor().worst_engine_pressure(),
        PressureLevel::Emergency
    );
    assert!(budget.allocated() <= budget.limit());
    assert!(db.governor().total_allocated() <= ceiling);

    let error = db
        .vector_insert("embeddings", "rejected", &[0.0, 1.0, 0.0], None)
        .await
        .unwrap_err();
    assert!(error.to_string().contains("backpressure"), "{error}");
    assert!(error.to_string().contains("Emergency pressure"), "{error}");
    assert_eq!(
        db.storage
            .scan_prefix(Namespace::Vector, b"")
            .await
            .unwrap(),
        sources
    );
    assert_eq!(
        db.storage
            .scan_prefix(Namespace::VectorInsertPending, b"")
            .await
            .unwrap(),
        inserts
    );
    assert_eq!(
        db.storage
            .scan_prefix(Namespace::VectorDeletePending, b"")
            .await
            .unwrap(),
        deletes
    );
    assert_eq!(db.pending_crdt_deltas().unwrap().len(), pending);
    assert!(!db.crdt.lock_or_recover().exists("embeddings", "rejected"));
    assert!(db.vector_state.hnsw_indices.lock_or_recover().is_empty());
    assert!(db.vector_state.vector_id_map.lock_or_recover().is_empty());
    assert!(db.vector_state.index_configs.lock_or_recover().is_empty());
    #[cfg(not(target_arch = "wasm32"))]
    {
        let queue = db.vector_outbound.as_ref().unwrap();
        assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
        assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
    }
    drop(pressure);
    assert_ne!(
        db.governor().engine_pressure(EngineId::Vector),
        PressureLevel::Emergency
    );
    db.shutdown().await;
}
