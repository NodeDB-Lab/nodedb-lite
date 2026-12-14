// SPDX-License-Identifier: Apache-2.0

//! Sublinear single-row and single-edge write latency in local-only mode
//! (`sync_enabled == false`).

use std::collections::HashMap;
use std::fmt::Write as _;
use std::ops::Range;
use std::sync::Arc;
use std::time::{Duration, Instant};

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::{
    Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem, StorageEngine,
};
use nodedb_types::document::Document;
use nodedb_types::graph::Direction;
use nodedb_types::id::NodeId;
use nodedb_types::protocol::EdgeWrite;
use nodedb_types::value::Value;

const DOC_SMALL_N: usize = 200;
const DOC_LARGE_N: usize = 3_000;
const EDGE_SMALL_N: usize = 500;
const EDGE_LARGE_N: usize = 15_000;
const SAMPLE_OPS: usize = 20;
const SEED_BATCH: usize = 500;

async fn open_local() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            sync_enabled: false,
            auto_flush_ms: 0,
            memory_budget: 2 << 30,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open local-only db")
}

fn flat_doc(i: usize) -> Document {
    let mut doc = Document::new(format!("doc-{i}"));
    doc.set("title", Value::String(format!("item-{i}"))).set(
        "seq",
        Value::Integer(i64::try_from(i).expect("seq fits i64")),
    );
    doc
}

fn nested_doc(i: usize) -> Document {
    let seq = i64::try_from(i).expect("seq fits i64");
    let mut meta = HashMap::new();
    meta.insert("tier".to_owned(), Value::String("gold".to_owned()));
    meta.insert("rank".to_owned(), Value::Integer(seq));

    let tags = Value::Array(vec![
        Value::String("alpha".to_owned()),
        Value::String(format!("tag-{i}")),
    ]);

    let mut doc = Document::new(format!("nested-{i}"));
    doc.set("meta", Value::Object(meta)).set("tags", tags);
    doc
}

async fn seed_docs<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
    range: Range<usize>,
    nested: bool,
) {
    let mut start = range.start;
    while start < range.end {
        let end = (start + SEED_BATCH).min(range.end);
        let mut ndjson = String::with_capacity((end - start) * 64);
        for i in start..end {
            if nested {
                writeln!(
                    ndjson,
                    "{{\"id\":\"nested-{i}\",\"meta\":{{\"tier\":\"gold\",\"rank\":{i}}},\"tags\":[\"alpha\",\"tag-{i}\"]}}"
                )
                .expect("format ndjson");
            } else {
                writeln!(
                    ndjson,
                    "{{\"id\":\"doc-{i}\",\"title\":\"item-{i}\",\"seq\":{i}}}"
                )
                .expect("format ndjson");
            }
        }
        db.copy_from_ndjson(collection, &ndjson)
            .await
            .expect("seed docs via ndjson");
        start = end;
    }
}

async fn count_rows<S: StorageEngine>(db: &NodeDbLite<S>, collection: &str) -> i64 {
    let res = db
        .execute_sql(&format!("SELECT COUNT(*) FROM {collection}"), &[])
        .await
        .expect("count rows");
    match res.rows.first().and_then(|row| row.first()) {
        Some(Value::Integer(n)) => *n,
        other => panic!("unexpected COUNT(*) result for {collection}: {other:?}"),
    }
}

fn node(id: &str) -> NodeId {
    NodeId::from_validated(id.to_owned())
}

fn sample_edge(i: usize) -> EdgeWrite {
    EdgeWrite::new(
        node(&format!("u{}", i % 200)),
        node(&format!("v{i}")),
        "LINK",
    )
}

fn assert_sublinear(op: &str, t_small: Duration, t_large: Duration) {
    let limit = t_small.saturating_mul(4) + Duration::from_micros(500);
    assert!(
        t_large <= limit,
        "{op}: large-N mean {t_large:?} exceeded 4 * small-N ({t_small:?}) + 500µs ({limit:?})"
    );
}

#[tokio::test]
async fn local_document_put_stays_sublinear_with_collection_size() {
    let db = open_local().await;
    db.execute_sql("CREATE COLLECTION docs", &[])
        .await
        .expect("create collection");

    seed_docs(&db, "docs", 0..DOC_SMALL_N, false).await;

    let start_small = Instant::now();
    for i in DOC_SMALL_N..(DOC_SMALL_N + SAMPLE_OPS) {
        db.document_put("docs", flat_doc(i))
            .await
            .expect("small-N document_put");
    }
    let t_small = start_small.elapsed() / SAMPLE_OPS as u32;

    seed_docs(&db, "docs", (DOC_SMALL_N + SAMPLE_OPS)..DOC_LARGE_N, false).await;

    let start_large = Instant::now();
    for i in DOC_LARGE_N..(DOC_LARGE_N + SAMPLE_OPS) {
        db.document_put("docs", flat_doc(i))
            .await
            .expect("large-N document_put");
    }
    let t_large = start_large.elapsed() / SAMPLE_OPS as u32;

    assert_sublinear("document_put", t_small, t_large);

    let total = DOC_LARGE_N + SAMPLE_OPS;
    assert_eq!(count_rows(&db, "docs").await, total as i64);
    for idx in [0, DOC_SMALL_N + 5, 1_500, total - 1] {
        let got = db
            .document_get("docs", &format!("doc-{idx}"))
            .await
            .expect("document_get")
            .expect("document present");
        assert_eq!(got.get_str("title"), Some(format!("item-{idx}").as_str()));
        assert_eq!(got.get("seq"), Some(&Value::Integer(idx as i64)));
    }

    db.shutdown().await;
}

#[tokio::test]
async fn local_graph_insert_edges_stays_sublinear_with_edge_count() {
    let db = open_local().await;

    let initial: Vec<EdgeWrite> = (0..EDGE_SMALL_N).map(sample_edge).collect();
    db.graph_insert_edges("g", &initial)
        .await
        .expect("seed initial edges");

    let start_small = Instant::now();
    for i in EDGE_SMALL_N..(EDGE_SMALL_N + SAMPLE_OPS) {
        db.graph_insert_edges("g", &[sample_edge(i)])
            .await
            .expect("small-E graph_insert_edges");
    }
    let t_small = start_small.elapsed() / SAMPLE_OPS as u32;

    let mut start = EDGE_SMALL_N + SAMPLE_OPS;
    while start < EDGE_LARGE_N {
        let end = (start + SEED_BATCH).min(EDGE_LARGE_N);
        let batch: Vec<EdgeWrite> = (start..end).map(sample_edge).collect();
        db.graph_insert_edges("g", &batch)
            .await
            .expect("seed edge batch");
        start = end;
    }

    let start_large = Instant::now();
    for i in EDGE_LARGE_N..(EDGE_LARGE_N + SAMPLE_OPS) {
        db.graph_insert_edges("g", &[sample_edge(i)])
            .await
            .expect("large-E graph_insert_edges");
    }
    let t_large = start_large.elapsed() / SAMPLE_OPS as u32;

    assert_sublinear("graph_insert_edges", t_small, t_large);

    let last = EDGE_LARGE_N + SAMPLE_OPS - 1;
    let src = format!("u{}", last % 200);
    let dst = format!("v{last}");
    let sub = db
        .graph_traverse("g", &node(&src), 1, Direction::Out, None)
        .await
        .expect("graph_traverse");
    assert!(
        sub.edges
            .iter()
            .any(|e| e.from.as_str() == src && e.to.as_str() == dst && e.label == "LINK"),
        "expected newly inserted edge ({src})-[LINK]->({dst}) in traversal"
    );

    let stats = db.graph_stats(Some("g"), None).await.expect("graph_stats");
    assert_eq!(stats.first().map(|s| s.edge_count), Some(last as u64 + 1));

    db.shutdown().await;
}

#[tokio::test]
async fn local_nested_document_put_stays_sublinear_with_collection_size() {
    let db = open_local().await;
    db.execute_sql("CREATE COLLECTION nested_docs", &[])
        .await
        .expect("create collection");

    seed_docs(&db, "nested_docs", 0..DOC_SMALL_N, true).await;

    let start_small = Instant::now();
    for i in DOC_SMALL_N..(DOC_SMALL_N + SAMPLE_OPS) {
        db.document_put("nested_docs", nested_doc(i))
            .await
            .expect("small-N nested document_put");
    }
    let t_small = start_small.elapsed() / SAMPLE_OPS as u32;

    seed_docs(
        &db,
        "nested_docs",
        (DOC_SMALL_N + SAMPLE_OPS)..DOC_LARGE_N,
        true,
    )
    .await;

    let start_large = Instant::now();
    for i in DOC_LARGE_N..(DOC_LARGE_N + SAMPLE_OPS) {
        db.document_put("nested_docs", nested_doc(i))
            .await
            .expect("large-N nested document_put");
    }
    let t_large = start_large.elapsed() / SAMPLE_OPS as u32;

    assert_sublinear("nested document_put", t_small, t_large);

    let total = DOC_LARGE_N + SAMPLE_OPS;
    assert_eq!(count_rows(&db, "nested_docs").await, total as i64);
    for idx in [0, DOC_SMALL_N + 5, 1_500, total - 1] {
        let got = db
            .document_get("nested_docs", &format!("nested-{idx}"))
            .await
            .expect("document_get")
            .expect("nested document present");
        let expected = nested_doc(idx);
        assert_eq!(got.get("meta"), expected.get("meta"));
        assert_eq!(got.get("tags"), expected.get("tags"));
    }

    db.shutdown().await;
}

#[tokio::test]
async fn local_document_delete_stays_sublinear_with_collection_size() {
    let db = open_local().await;
    db.execute_sql("CREATE COLLECTION del_small", &[])
        .await
        .expect("create small collection");
    db.execute_sql("CREATE COLLECTION del_large", &[])
        .await
        .expect("create large collection");

    seed_docs(&db, "del_small", 0..DOC_SMALL_N, false).await;
    seed_docs(&db, "del_large", 0..DOC_LARGE_N, false).await;

    let start_small = Instant::now();
    for i in 0..SAMPLE_OPS {
        db.document_delete("del_small", &format!("doc-{i}"))
            .await
            .expect("small-N document_delete");
    }
    let t_small = start_small.elapsed() / SAMPLE_OPS as u32;

    let start_large = Instant::now();
    for i in 0..SAMPLE_OPS {
        db.document_delete("del_large", &format!("doc-{i}"))
            .await
            .expect("large-N document_delete");
    }
    let t_large = start_large.elapsed() / SAMPLE_OPS as u32;

    assert_sublinear("document_delete", t_small, t_large);

    for i in 0..SAMPLE_OPS {
        let id = format!("doc-{i}");
        assert!(
            db.document_get("del_small", &id)
                .await
                .expect("get deleted small")
                .is_none()
        );
        assert!(
            db.document_get("del_large", &id)
                .await
                .expect("get deleted large")
                .is_none()
        );
    }
    assert_eq!(
        count_rows(&db, "del_small").await,
        (DOC_SMALL_N - SAMPLE_OPS) as i64
    );
    assert_eq!(
        count_rows(&db, "del_large").await,
        (DOC_LARGE_N - SAMPLE_OPS) as i64
    );

    db.shutdown().await;
}

#[tokio::test]
async fn local_persisted_rows_reload_from_pagedb_without_loro() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("local_reload.pagedb");
    let config = || LiteConfig {
        sync_enabled: false,
        auto_flush_ms: 0,
        memory_budget: 2 << 30,
        ..LiteConfig::default()
    };

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open pagedb");
        let db = NodeDbLite::open_with_config(storage, config())
            .await
            .expect("open db");
        db.execute_sql("CREATE COLLECTION docs", &[])
            .await
            .expect("create collection");
        seed_docs(&db, "docs", 0..50, true).await;
        db.document_put("docs", nested_doc(99))
            .await
            .expect("put nested");
        db.document_delete("docs", "nested-0")
            .await
            .expect("delete nested-0");
        db.flush().await.expect("flush");
        assert_eq!(db.crdt_snapshot_export_count(), 0);
        db.shutdown().await;
    }

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("reopen pagedb");
    let db = NodeDbLite::open_with_config(storage, config())
        .await
        .expect("reopen db");
    assert_eq!(db.crdt_snapshot_export_count(), 0);
    assert_eq!(count_rows(&db, "docs").await, 50);
    assert!(
        db.document_get("docs", "nested-0")
            .await
            .expect("get deleted")
            .is_none()
    );
    let got = db
        .document_get("docs", "nested-99")
        .await
        .expect("get nested-99")
        .expect("nested-99 present");
    let expected = nested_doc(99);
    assert_eq!(got.get("meta"), expected.get("meta"));
    assert_eq!(got.get("tags"), expected.get("tags"));
    db.shutdown().await;
}
