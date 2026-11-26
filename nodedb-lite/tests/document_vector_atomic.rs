// SPDX-License-Identifier: Apache-2.0
//! A document and its vector commit in one storage batch.
//!
//! Each case writes with `document_put_with_vector`, closes the store without
//! `flush`, and reopens it. `shutdown` stops background tasks and persists no
//! document state, so only the write's own batch can hold the row and vector.
#![cfg(not(target_arch = "wasm32"))]

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};
use nodedb_types::document::Document;
use nodedb_types::value::Value;

fn doc(id: &str, body: &str) -> Document {
    let mut d = Document::new(id);
    d.set("body", Value::String(body.into()));
    d
}

fn embedding() -> Vec<f32> {
    (0..8).map(|i| i as f32 + 0.5).collect()
}

/// Open with auto-flush off, so no background flush persists the write.
async fn open(path: &Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let config = LiteConfig {
        auto_flush_ms: 0,
        ..LiteConfig::default()
    };
    NodeDbLite::open_at_path_with_config(path, Encryption::Plaintext, config)
        .await
        .unwrap()
}

/// Close the store without a flush, so no later write persists the source.
async fn close_without_flush(db: Arc<NodeDbLite<PagedbStorageDefault>>) {
    db.shutdown().await;
    drop(db);
}

async fn assert_body(
    db: &NodeDbLite<PagedbStorageDefault>,
    collection: &str,
    id: &str,
    body: &str,
) {
    let stored = db
        .document_get(collection, id)
        .await
        .unwrap()
        .unwrap_or_else(|| panic!("document {collection}/{id} is missing after reopen"));
    assert_eq!(
        stored.get("body"),
        Some(&Value::String(body.into())),
        "document {collection}/{id} lost its fields after reopen: {stored:?}"
    );
}

async fn search_ids(db: &NodeDbLite<PagedbStorageDefault>, collection: &str) -> Vec<String> {
    db.vector_search(collection, &embedding(), 5, None, None)
        .await
        .unwrap()
        .into_iter()
        .map(|hit| hit.id)
        .collect()
}

#[tokio::test]
async fn same_collection_row_and_vector_survive_reopen_without_flush() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    db.document_put_with_vector("docs", doc("a", "alpha"), "docs", "a", &embedding())
        .await
        .unwrap();
    close_without_flush(db).await;

    let db = open(dir.path()).await;
    assert_body(&db, "docs", "a", "alpha").await;
    let ids = search_ids(&db, "docs").await;
    assert!(
        ids.iter().any(|id| id == "a"),
        "the vector of docs/a is missing after reopen: {ids:?}"
    );
}

#[tokio::test]
async fn separate_collections_row_and_vector_survive_reopen_without_flush() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    db.document_put_with_vector(
        "notes",
        doc("n1", "note body"),
        "embeddings",
        "v1",
        &embedding(),
    )
    .await
    .unwrap();
    close_without_flush(db).await;

    let db = open(dir.path()).await;
    assert_body(&db, "notes", "n1", "note body").await;
    let ids = search_ids(&db, "embeddings").await;
    assert!(
        ids.iter().any(|id| id == "v1"),
        "the vector embeddings/v1 is missing after reopen: {ids:?}"
    );
    assert!(
        search_ids(&db, "notes").await.is_empty(),
        "the document collection holds no vector index"
    );
}

#[tokio::test]
async fn empty_embedding_persists_the_document_alone() {
    let dir = tempfile::tempdir().unwrap();
    let db = open(dir.path()).await;
    db.document_put_with_vector("docs", doc("c", "text only"), "docs", "c", &[])
        .await
        .unwrap();
    close_without_flush(db).await;

    let db = open(dir.path()).await;
    assert_body(&db, "docs", "c", "text only").await;
    let ids = search_ids(&db, "docs").await;
    assert!(
        ids.is_empty(),
        "an empty embedding writes no vector: {ids:?}"
    );
}
