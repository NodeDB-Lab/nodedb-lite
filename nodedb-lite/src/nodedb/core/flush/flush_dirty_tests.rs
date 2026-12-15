// SPDX-License-Identifier: Apache-2.0

//! Regression tests for selective dirty flush, epoch fencing, and concurrency
//! outside `admit_exclusive`.

#[path = "flush_dirty_support.rs"]
mod support;

use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_types::Value;
use nodedb_types::document::Document;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::graph::Direction;
use nodedb_types::id::NodeId;

use crate::nodedb::LockExt;
use crate::storage::graph_segment_ext::GraphSegmentExt;
use crate::storage::spatial_segment_ext::SpatialSegmentExt;
use crate::{LiteConfig, NodeDbLite};

use support::open_counting;

fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_owned())
}

#[tokio::test]
async fn unrelated_doc_and_single_edge_flush_only_dirty_artifacts() {
    let (db, counters) = open_counting().await;

    // Seed two graphs, vector, FTS, and spatial.
    db.graph_insert_edge("g1", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    db.graph_insert_edge("g2", &node("c"), &node("d"), "E", None)
        .await
        .unwrap();
    db.vector_insert("vecs", "v1", &[1.0, 0.0], None)
        .await
        .unwrap();
    let mut article = Document::new("art1");
    article.set("body", Value::String("searchable text".into()));
    db.document_put("articles", article).await.unwrap();
    db.flush().await.unwrap();
    assert!(!db.is_dirty());

    // 1. Write 1 unrelated numeric document (touches CRDT only, not CSR, vector, FTS, spatial).
    counters.reset();
    let mut metric = Document::new("m1");
    metric.set("count", Value::Integer(42));
    db.document_put("metrics", metric).await.unwrap();
    db.flush().await.unwrap();

    assert_eq!(counters.graph_writes.load(Ordering::SeqCst), 0);
    assert_eq!(counters.vector_writes.load(Ordering::SeqCst), 0);
    assert_eq!(counters.fts_writes.load(Ordering::SeqCst), 0);
    assert_eq!(counters.spatial_writes.load(Ordering::SeqCst), 0);
    assert_eq!(counters.crdt_delta_scans.load(Ordering::SeqCst), 0);
    assert!(!db.is_dirty());

    // 2. Write 1 edge in g1 -> rewrites ONLY g1 CSR, NOT g2, vector, or FTS.
    counters.reset();
    db.graph_insert_edge("g1", &node("b"), &node("e"), "E", None)
        .await
        .unwrap();
    db.flush().await.unwrap();

    assert_eq!(counters.graph_writes.load(Ordering::SeqCst), 1);
    assert_eq!(
        *counters.graph_write_names.lock().unwrap(),
        vec!["g1".to_string()]
    );
    assert_eq!(counters.vector_writes.load(Ordering::SeqCst), 0);
    assert_eq!(counters.fts_writes.load(Ordering::SeqCst), 0);
    assert_eq!(counters.spatial_writes.load(Ordering::SeqCst), 0);
    assert!(!db.is_dirty());
}

#[tokio::test]
async fn concurrent_write_during_flush_phase2_is_unblocked_and_stays_dirty_until_next_flush() {
    let (db, counters) = open_counting().await;
    db.graph_insert_edge("g1", &node("a"), &node("b"), "E", None)
        .await
        .unwrap();
    db.flush().await.unwrap();

    // Dirty g1 and pause flush Phase 2 inside write_graph_segment.
    db.graph_insert_edge("g1", &node("b"), &node("c"), "E", None)
        .await
        .unwrap();
    counters
        .pause_next_graph_write
        .store(true, Ordering::SeqCst);

    let flusher = Arc::clone(&db);
    let flush_task = tokio::spawn(async move { flusher.flush().await });
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        counters.graph_write_entered.notified(),
    )
    .await
    .unwrap();

    // Concurrent edge + vector writes must NOT be blocked while Phase 2 runs!
    tokio::time::timeout(
        std::time::Duration::from_secs(2),
        db.graph_insert_edge("g1", &node("c"), &node("d"), "E", None),
    )
    .await
    .expect("concurrent edge write must not block on flush Phase 2")
    .unwrap();
    db.vector_insert("vecs", "v1", &[0.5, 0.5], None)
        .await
        .unwrap();

    counters.graph_write_release.notify_one();
    flush_task.await.unwrap().unwrap();

    // Because g1 mutated during Phase 2, Phase 3 must keep g1 dirty and keep CSR incomplete.
    assert!(db.is_dirty(), "concurrent writes during Phase 2 stay dirty");
    assert!(db.csr_state.lock_or_recover().is_dirty());
    assert!(
        !crate::engine::graph::checkpoint::is_complete(db.storage.as_ref())
            .await
            .unwrap(),
        "concurrent CSR mutation during Phase 2 must prevent persist_complete"
    );

    // Next flush commits everything cleanly.
    db.flush().await.unwrap();
    assert!(!db.is_dirty());
    assert!(
        crate::engine::graph::checkpoint::is_complete(db.storage.as_ref())
            .await
            .unwrap()
    );
    let trav = db
        .graph_traverse("g1", &node("a"), 3, Direction::Out, None)
        .await
        .unwrap();
    assert_eq!(trav.edges.len(), 3);
}

#[tokio::test]
async fn drop_truncate_purge_flush_reopen_removes_derived_artifacts() {
    let dir = tempfile::tempdir().unwrap();
    let cfg = || LiteConfig {
        auto_flush_ms: 0,
        auto_compact_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };

    {
        let storage = crate::PagedbStorageDefault::open(dir.path(), crate::Encryption::Plaintext)
            .await
            .unwrap();
        let db = NodeDbLite::open_with_config(storage, cfg()).await.unwrap();
        db.graph_insert_edge("g_drop", &node("a"), &node("b"), "E", None)
            .await
            .unwrap();
        db.vector_insert("v_drop", "doc1", &[1.0, 2.0], None)
            .await
            .unwrap();
        db.spatial_insert(
            "s_drop",
            "loc",
            "d1",
            &SridGeometry::wgs84(Geometry::point(1.0, 2.0)),
        )
        .await
        .unwrap();
        db.sparse_insert("sp_drop", "f", "d1", &[(1, 1.0)])
            .await
            .unwrap();
        let mut doc = Document::new("d1");
        doc.set("body", Value::String("ephemeral".into()));
        db.document_put("f_drop", doc).await.unwrap();
        db.flush().await.unwrap();

        db.execute_sql("DROP COLLECTION v_drop", &[]).await.unwrap();
        db.execute_sql("DROP COLLECTION f_drop", &[]).await.unwrap();
        db.execute_sql("DROP COLLECTION s_drop", &[]).await.unwrap();
        db.execute_sql("DROP COLLECTION sp_drop", &[])
            .await
            .unwrap();
        db.drop_collection_sync_state("__edges__g_drop")
            .await
            .unwrap();
        db.query_engine
            .purge_collection_local("g_drop")
            .await
            .unwrap();
        db.flush().await.unwrap();
        assert!(!db.is_dirty());
        db.shutdown().await;
    }

    {
        let storage = crate::PagedbStorageDefault::open(dir.path(), crate::Encryption::Plaintext)
            .await
            .unwrap();
        let db = NodeDbLite::open_with_config(storage, cfg()).await.unwrap();
        assert!(!db.csr.lock_or_recover().contains_key("g_drop"));
        let res = db
            .graph_traverse("g_drop", &node("a"), 1, Direction::Out, None)
            .await
            .unwrap();
        assert!(res.edges.is_empty());
        assert!(
            db.storage
                .open_graph_segment("g_drop")
                .await
                .unwrap()
                .is_none()
        );
        assert!(db.fts_state.manager.lock_or_recover().collection_count() == 0);
        assert!(db.vector_state.hnsw_indices.lock_or_recover().is_empty());
        assert!(db.spatial.lock_or_recover().is_empty());
        assert!(
            db.storage
                .open_spatial_segment("s_drop", "loc")
                .await
                .unwrap()
                .is_none()
        );
        assert!(db.sparse_state.manager.lock_or_recover().is_empty());
        assert_eq!(db.sparse_state.manager.lock_or_recover().index_count(), 0);
        db.shutdown().await;
    }
}
