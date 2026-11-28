// SPDX-License-Identifier: Apache-2.0

//! Sparse-vector search integration tests.
//!
//! Exercises the public API only: documents carrying a sparse-vector literal
//! field are indexed automatically on write, and `sparse_search` scores them by
//! dot product over the inverted index. Explicit inserts and deletes are
//! durable without a flush, and a truncate or drop removes them.

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::value::Value;

const COLLECTION: &str = "embeddings";
const FIELD: &str = "terms";

async fn open_mem() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

/// A document whose `terms` field holds a sparse-vector literal.
fn sparse_doc(id: &str, literal: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set(FIELD, Value::String(literal.to_string()));
    doc.set("label", Value::String(format!("document {id}")));
    doc
}

fn ids(hits: &[(String, f32)]) -> Vec<&str> {
    hits.iter().map(|(id, _)| id.as_str()).collect()
}

#[tokio::test]
async fn search_returns_top_k_ordered_by_dot_product() {
    let db = open_mem().await;

    // Query is `{1: 1.0}`, so scores are exactly each document's weight on
    // dimension 1: high=4.0, mid=2.0, low=0.5.
    db.document_put(COLLECTION, sparse_doc("high", "{1: 4.0, 9: 0.1}"))
        .await
        .expect("put high");
    db.document_put(COLLECTION, sparse_doc("mid", "{1: 2.0}"))
        .await
        .expect("put mid");
    db.document_put(COLLECTION, sparse_doc("low", "{1: 0.5, 4: 3.0}"))
        .await
        .expect("put low");

    let hits = db
        .sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 10)
        .await
        .expect("sparse_search");

    assert_eq!(ids(&hits), vec!["high", "mid", "low"]);
    assert!((hits[0].1 - 4.0).abs() < 1e-6, "score was {}", hits[0].1);
    assert!((hits[2].1 - 0.5).abs() < 1e-6, "score was {}", hits[2].1);

    // top_k truncates from the head of the ranking.
    let top_two = db
        .sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 2)
        .await
        .expect("sparse_search top 2");
    assert_eq!(ids(&top_two), vec!["high", "mid"]);
}

#[tokio::test]
async fn document_sharing_no_dimension_is_excluded() {
    let db = open_mem().await;

    db.document_put(COLLECTION, sparse_doc("overlapping", "{1: 1.0}"))
        .await
        .expect("put overlapping");
    db.document_put(COLLECTION, sparse_doc("disjoint", "{777: 9.0}"))
        .await
        .expect("put disjoint");

    let hits = db
        .sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 10)
        .await
        .expect("sparse_search");

    assert_eq!(
        ids(&hits),
        vec!["overlapping"],
        "a document with no shared dimension scores 0 and must not be returned"
    );
}

#[tokio::test]
async fn upsert_replaces_postings_instead_of_duplicating() {
    let db = open_mem().await;

    db.document_put(COLLECTION, sparse_doc("d1", "{1: 1.0, 2: 1.0}"))
        .await
        .expect("first put");
    db.document_put(COLLECTION, sparse_doc("d1", "{1: 5.0}"))
        .await
        .expect("second put");

    let hits = db
        .sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 10)
        .await
        .expect("sparse_search dim 1");
    assert_eq!(hits.len(), 1, "re-indexing must not duplicate the document");
    assert!((hits[0].1 - 5.0).abs() < 1e-6, "score was {}", hits[0].1);

    let dropped = db
        .sparse_search(COLLECTION, FIELD, &[(2, 1.0)], 10)
        .await
        .expect("sparse_search dim 2");
    assert!(
        dropped.is_empty(),
        "a dimension dropped by the new vector must leave no stale posting"
    );
}

#[tokio::test]
async fn delete_removes_document_from_results() {
    let db = open_mem().await;

    db.document_put(COLLECTION, sparse_doc("keep", "{1: 1.0}"))
        .await
        .expect("put keep");
    db.document_put(COLLECTION, sparse_doc("drop", "{1: 2.0}"))
        .await
        .expect("put drop");

    db.document_delete(COLLECTION, "drop")
        .await
        .expect("document_delete");

    let hits = db
        .sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 10)
        .await
        .expect("sparse_search");
    assert_eq!(ids(&hits), vec!["keep"]);
}

#[tokio::test]
async fn explicit_insert_and_delete_api_round_trip() {
    let db = open_mem().await;

    db.sparse_insert("manual", "vec", "a", &[(3, 1.0), (8, 0.5)])
        .await
        .expect("sparse_insert a");
    db.sparse_insert("manual", "vec", "b", &[(3, 0.25)])
        .await
        .expect("sparse_insert b");

    let hits = db
        .sparse_search("manual", "vec", &[(3, 1.0)], 10)
        .await
        .expect("sparse_search");
    assert_eq!(ids(&hits), vec!["a", "b"]);

    assert!(
        db.sparse_delete("manual", "vec", "a")
            .await
            .expect("sparse_delete")
    );
    assert!(
        !db.sparse_delete("manual", "vec", "a")
            .await
            .expect("sparse_delete"),
        "deleting an absent document reports false"
    );

    let hits = db
        .sparse_search("manual", "vec", &[(3, 1.0)], 10)
        .await
        .expect("sparse_search after delete");
    assert_eq!(ids(&hits), vec!["b"]);
}

#[tokio::test]
async fn search_on_unknown_collection_is_empty_not_an_error() {
    let db = open_mem().await;
    let hits = db
        .sparse_search("never_written", FIELD, &[(1, 1.0)], 10)
        .await
        .expect("sparse_search must not error on an unindexed collection");
    assert!(hits.is_empty());
}

#[tokio::test]
async fn non_finite_query_weight_is_rejected() {
    let db = open_mem().await;
    assert!(
        db.sparse_search(COLLECTION, FIELD, &[(1, f32::NAN)], 10)
            .await
            .is_err(),
        "a non-finite query weight must be a typed error, not a silent empty result"
    );
}

#[tokio::test]
async fn index_survives_flush_close_and_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sparse_test.db");

    let pre_restart: Vec<(String, f32)>;

    // ── First open: write, search, flush, drop ───────────────────────────────
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open storage");
        let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");

        for (id, literal) in [
            ("a", "{1: 3.0, 2: 1.0}"),
            ("b", "{1: 2.0}"),
            ("c", "{5: 9.0}"),
        ] {
            db.document_put(COLLECTION, sparse_doc(id, literal))
                .await
                .expect("document_put");
        }

        pre_restart = db
            .sparse_search(COLLECTION, FIELD, &[(1, 1.0), (2, 1.0)], 10)
            .await
            .expect("sparse_search before flush");
        assert_eq!(ids(&pre_restart), vec!["a", "b"]);

        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    // ── Second open: identical results, loaded from the checkpoint ───────────
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("reopen storage");
        let db = NodeDbLite::open(storage).await.expect("reopen NodeDbLite");

        let post_restart = db
            .sparse_search(COLLECTION, FIELD, &[(1, 1.0), (2, 1.0)], 10)
            .await
            .expect("sparse_search after restart");

        assert_eq!(
            ids(&post_restart),
            ids(&pre_restart),
            "reopen must return the same ranking without a rebuild"
        );
        for (before, after) in pre_restart.iter().zip(post_restart.iter()) {
            assert!(
                (before.1 - after.1).abs() < 1e-6,
                "score drifted across restart: {} vs {}",
                before.1,
                after.1
            );
        }

        // Writes after the restart still land in the restored index.
        db.document_put(COLLECTION, sparse_doc("d", "{1: 100.0}"))
            .await
            .expect("document_put after restart");
        let hits = db
            .sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 10)
            .await
            .expect("sparse_search after post-restart write");
        assert_eq!(ids(&hits), vec!["d", "a", "b"]);
    }
}

/// Open the store at `path` with no background flush, so only an explicit
/// flush stores the sparse checkpoint.
async fn open_durable(path: &std::path::Path) -> std::sync::Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open NodeDbLite")
}

/// Ranked `(doc_id, score)` hits.
type Hits = Vec<(String, f32)>;

/// Every hit for query `{1: 1.0}` in `COLLECTION.FIELD` and `manual.vec`.
async fn durable_hits(db: &NodeDbLite<PagedbStorageDefault>) -> (Hits, Hits) {
    (
        db.sparse_search(COLLECTION, FIELD, &[(1, 1.0)], 10)
            .await
            .expect("collection hits"),
        db.sparse_search("manual", "vec", &[(1, 1.0)], 10)
            .await
            .expect("manual hits"),
    )
}

#[tokio::test]
async fn explicit_writes_survive_reopen_without_a_flush() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sparse_explicit.db");
    let expected = {
        let db = open_durable(&path).await;
        db.document_put(COLLECTION, sparse_doc("derived", "{1: 2.0}"))
            .await
            .expect("document with a sparse field");
        db.document_put(COLLECTION, sparse_doc("hidden", "{1: 7.0}"))
            .await
            .expect("document whose entry the API deletes");
        db.flush()
            .await
            .expect("checkpoint before the explicit writes");
        db.sparse_insert(COLLECTION, FIELD, "derived", &[(1, 5.0)])
            .await
            .expect("override the derived entry");
        assert!(
            db.sparse_delete(COLLECTION, FIELD, "hidden")
                .await
                .expect("delete the derived entry")
        );
        db.sparse_insert("manual", "vec", "a", &[(1, 3.0)])
            .await
            .expect("insert a");
        db.sparse_insert("manual", "vec", "b", &[(1, 1.0)])
            .await
            .expect("insert b");
        assert!(
            db.sparse_delete("manual", "vec", "b")
                .await
                .expect("delete b")
        );
        let hits = durable_hits(&db).await;
        assert_eq!(hits.0, vec![("derived".into(), 5.0)]);
        assert_eq!(hits.1, vec![("a".into(), 3.0)]);
        db.shutdown().await;
        hits
    };
    {
        let db = open_durable(&path).await;
        assert_eq!(durable_hits(&db).await, expected, "reopen without a flush");
        db.flush().await.expect("flush retires the source rows");
        db.shutdown().await;
    }
    let db = open_durable(&path).await;
    assert_eq!(durable_hits(&db).await, expected, "reopen after a flush");
    // A document write replaces the explicit entry of its document.
    db.document_put(COLLECTION, sparse_doc("derived", "{1: 2.5}"))
        .await
        .expect("rewrite the document");
    db.shutdown().await;
    drop(db);
    let db = open_durable(&path).await;
    assert_eq!(
        durable_hits(&db).await.0,
        vec![("derived".into(), 2.5)],
        "the document write replaced the explicit entry"
    );
    db.shutdown().await;
}

#[tokio::test]
async fn truncate_and_drop_remove_explicit_entries_across_reopen() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("sparse_clear.db");
    {
        let db = open_durable(&path).await;
        for collection in [COLLECTION, "manual"] {
            db.execute_sql(&format!("CREATE COLLECTION {collection}"), &[])
                .await
                .expect("create collection");
        }
        db.document_put(COLLECTION, sparse_doc("derived", "{1: 2.0}"))
            .await
            .expect("document with a sparse field");
        db.sparse_insert(COLLECTION, FIELD, "flushed", &[(1, 3.0)])
            .await
            .expect("explicit entry in the checkpoint");
        db.flush().await.expect("checkpoint");
        db.sparse_insert(COLLECTION, FIELD, "unflushed", &[(1, 4.0)])
            .await
            .expect("explicit entry in a source row");
        db.document_put("manual", Document::new("row"))
            .await
            .expect("document of the dropped collection");
        db.sparse_insert("manual", "vec", "a", &[(1, 1.0)])
            .await
            .expect("explicit entry of the dropped collection");
        db.execute_sql(&format!("TRUNCATE {COLLECTION}"), &[])
            .await
            .expect("truncate");
        db.execute_sql("DROP COLLECTION manual", &[])
            .await
            .expect("drop");
        assert_eq!(durable_hits(&db).await, (Vec::new(), Vec::new()));
        db.shutdown().await;
    }
    let db = open_durable(&path).await;
    assert_eq!(
        durable_hits(&db).await,
        (Vec::new(), Vec::new()),
        "after reopen"
    );
    db.sparse_insert(COLLECTION, FIELD, "later", &[(1, 1.0)])
        .await
        .expect("insert after the truncate");
    assert_eq!(durable_hits(&db).await.0, vec![("later".into(), 1.0)]);
    db.shutdown().await;
}

#[tokio::test]
async fn strict_and_columnar_rows_answer_their_primary_key_id() {
    let db = open_mem().await;
    for (name, storage) in [("strict_terms", "strict"), ("columnar_terms", "columnar")] {
        db.execute_sql(
            &format!(
                "CREATE COLLECTION {name} (id TEXT NOT NULL PRIMARY KEY, terms TEXT) \
                 WITH storage = '{storage}'"
            ),
            &[],
        )
        .await
        .expect("create collection");
        db.execute_sql(
            &format!(
                "INSERT INTO {name} (id, terms) VALUES ('r1', '{{1: 2.0}}'), ('r2', '{{1: 1.0}}')"
            ),
            &[],
        )
        .await
        .expect("insert rows");
        db.sparse_insert(name, "terms", "loose", &[(1, 0.5)])
            .await
            .expect("explicit entry of an id with no row");
        let hits = db
            .sparse_search(name, "terms", &[(1, 1.0)], 10)
            .await
            .expect("sparse_search");
        assert_eq!(
            hits,
            vec![
                ("r1".to_string(), 2.0),
                ("r2".to_string(), 1.0),
                ("loose".to_string(), 0.5)
            ],
            "{storage}: each row answers its primary-key id"
        );
    }
}
