// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::compact` removes deleted vectors from the HNSW graphs.
//!
//! A delete leaves a soft-deleted node in its graph, and a flush persists it.
//! Compaction removes every such node no retained system-time cut reads, and
//! persists the compacted graph, so a reopen loads it without the node. A
//! bitemporal collection keeps the nodes a past cut reads.

use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};
use nodedb_types::document::Document;
use nodedb_types::value::Value;

type Db = Arc<NodeDbLite<PagedbStorageDefault>>;

async fn open(path: &Path) -> Db {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            auto_compact_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

async fn close(db: Db) {
    db.flush().await.expect("flush");
    db.shutdown().await;
}

fn vector(i: u32) -> Vec<f32> {
    let x = i as f32;
    vec![x, (x * 0.37).sin(), (x * 0.11).cos(), 1.0]
}

/// The ids of the nearest live documents to each probe, in rank order.
async fn rankings(db: &Db) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    for probe in [0, 7, 13, 19] {
        let hits = db
            .vector_search("docs", &vector(probe), 5, None, None)
            .await
            .expect("search");
        out.push(hits.into_iter().map(|hit| hit.id).collect());
    }
    out
}

/// Nodes held across the resident HNSW graphs, deleted ones included.
async fn graph_nodes(db: &Db) -> usize {
    // A search loads the graph when it is not resident.
    db.vector_search("docs", &vector(0), 1, None, None)
        .await
        .expect("search");
    db.health().engines.hnsw_total_vectors
}

#[tokio::test]
async fn compaction_removes_deleted_vectors_across_a_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("compact.pagedb");
    let db = open(&path).await;
    for i in 0..20 {
        db.vector_insert("docs", &format!("d{i}"), &vector(i), None)
            .await
            .expect("insert");
    }
    for i in (0..20).filter(|i| i % 3 == 0) {
        db.vector_delete("docs", &format!("d{i}"))
            .await
            .expect("delete");
    }
    db.flush().await.expect("flush");
    let before = rankings(&db).await;
    assert!(
        before.iter().flatten().all(|id| id != "d0"),
        "a deleted document is no hit"
    );
    assert_eq!(graph_nodes(&db).await, 20, "a delete keeps its node");

    let outcome = db.compact().await.expect("compact");
    assert_eq!(outcome.vector_nodes_removed, 7);
    assert_eq!(graph_nodes(&db).await, 13);
    assert_eq!(rankings(&db).await, before, "live results stay the same");

    let again = db.compact().await.expect("second compact");
    assert_eq!(
        again.vector_nodes_removed, 0,
        "a second compaction removes nothing"
    );
    close(db).await;

    let db = open(&path).await;
    assert_eq!(
        graph_nodes(&db).await,
        13,
        "the reopened graph holds no node of a deleted document"
    );
    assert_eq!(rankings(&db).await, before);
    let hits = db
        .vector_search("docs", &vector(0), 20, None, None)
        .await
        .expect("search");
    assert!(hits.iter().all(|hit| hit.id != "d0"));
    assert_eq!(
        db.compact().await.expect("compact").vector_nodes_removed,
        0,
        "the reopened graph holds no tombstone to remove"
    );
    db.shutdown().await;
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_millis() as i64
}

async fn put(db: &Db, collection: &str, id: &str) {
    let mut doc = Document::new(id);
    doc.set("tag", Value::String(id.into()));
    db.document_put(collection, doc).await.expect("put");
}

async fn ids(db: &Db, as_of: &str) -> Vec<String> {
    let sql =
        format!("SELECT id FROM vt ORDER BY vector_distance(emb, ARRAY[1.0, 0.0]) LIMIT 5 {as_of}");
    let result = db
        .execute_sql(&sql, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL {sql:?}: {e}"));
    let mut ids: Vec<String> = result
        .rows
        .into_iter()
        .map(|row| match &row[0] {
            Value::String(s) => s.clone(),
            other => panic!("id column holds {other:?}"),
        })
        .collect();
    ids.sort();
    ids
}

#[tokio::test]
async fn compaction_keeps_the_nodes_a_past_cut_reads() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("bitemporal.pagedb");
    let db = open(&path).await;
    db.execute_sql("CREATE COLLECTION vt WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    put(&db, "vt", "gone").await;
    db.vector_insert_field("vt", "emb", "gone", &[1.0, 0.0], None)
        .await
        .expect("vector");
    tokio::time::sleep(Duration::from_millis(5)).await;
    let cut = now_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;
    put(&db, "vt", "late").await;
    db.vector_insert_field("vt", "emb", "late", &[1.0, 0.1], None)
        .await
        .expect("vector");
    db.vector_delete_field("vt", "emb", "gone")
        .await
        .expect("vector delete");
    db.document_delete("vt", "gone").await.expect("delete");
    let at_cut = format!("AS OF SYSTEM TIME {cut}");
    assert_eq!(ids(&db, "").await, ["late"]);
    assert_eq!(ids(&db, &at_cut).await, ["gone"]);

    let outcome = db.compact().await.expect("compact");
    assert_eq!(
        outcome.vector_nodes_removed, 0,
        "a past cut reads the ended node"
    );
    assert_eq!(ids(&db, &at_cut).await, ["gone"]);
    close(db).await;

    let db = open(&path).await;
    assert_eq!(ids(&db, "").await, ["late"]);
    assert_eq!(ids(&db, &at_cut).await, ["gone"]);
    assert_eq!(db.compact().await.expect("compact").vector_nodes_removed, 0);
    db.shutdown().await;
}

/// Auto-compaction every 100 ms runs beside vector writes and flushes. Every
/// write finishes, and the graph ends without the deleted nodes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn auto_compaction_beside_writes_and_flushes_never_blocks_them() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("compact_busy.pagedb");
    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let db: Db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            auto_compact_ms: 100,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db");
    let work = async {
        for round in 0u32..10 {
            for i in 0..20 {
                let id = format!("d{i}");
                db.vector_insert("docs", &id, &vector(round * 20 + i), None)
                    .await
                    .expect("insert");
                if i % 2 == 0 {
                    db.vector_delete("docs", &id).await.expect("delete");
                }
            }
            db.flush().await.expect("flush");
            db.kv_put("kv", &format!("k{round}"), b"v")
                .await
                .expect("kv_put");
        }
    };
    tokio::time::timeout(Duration::from_secs(300), work)
        .await
        .expect("writes and flushes finish beside auto-compaction");
    tokio::time::timeout(Duration::from_secs(30), db.compact())
        .await
        .expect("a manual compaction finishes")
        .expect("compact");
    assert_eq!(
        graph_nodes(&db).await,
        10,
        "only the 10 live documents stay"
    );
    close(db).await;
}

/// A retained deleted node keeps compaction working on every tick. KV
/// writes and flushes on one runtime thread still finish beside it.
#[tokio::test]
async fn auto_compaction_with_a_retained_node_never_blocks_kv_writes() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("retained_busy.pagedb");
    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let db: Db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            auto_compact_ms: 100,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db");
    db.execute_sql("CREATE COLLECTION vt WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    put(&db, "vt", "gone").await;
    db.vector_insert_field("vt", "emb", "gone", &[1.0, 0.0], None)
        .await
        .expect("vector");
    db.vector_delete_field("vt", "emb", "gone")
        .await
        .expect("vector delete");
    let work = async {
        for i in 0u32..200 {
            db.kv_put("col", &format!("k{i}"), &[0xAB; 256])
                .await
                .expect("kv_put");
        }
        for i in 0u32..150 {
            db.kv_delete("col", &format!("k{i}"))
                .await
                .expect("kv_delete");
        }
        db.flush().await.expect("flush");
        tokio::time::sleep(Duration::from_millis(350)).await;
        db.kv_put("col", "after", b"v").await.expect("kv_put after");
    };
    tokio::time::timeout(Duration::from_secs(300), work)
        .await
        .expect("KV writes and flushes finish beside auto-compaction");
    close(db).await;
}
