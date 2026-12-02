// SPDX-License-Identifier: Apache-2.0

//! `CONVERT COLLECTION` is all or nothing.
//!
//! - A document the target schema refuses fails the conversion, and every
//!   document stays where it was.
//! - A conversion that succeeds moves every document, and the rows stay
//!   text-searchable.
//!
//! Run with:
//!   cargo nextest run -p nodedb-lite --test collection_conversion

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::text_search::TextSearchParams;

async fn open_test_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open_in_memory");
    NodeDbLite::open(storage).await.expect("NodeDbLite::open")
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|e| panic!("SQL {statement:?}: {e}"));
}

async fn seed(db: &NodeDbLite<PagedbStorageMem>) {
    sql(db, "CREATE COLLECTION notes").await;
    sql(
        db,
        "INSERT INTO notes (id, title) VALUES ('n1', 'rust guide')",
    )
    .await;
}

#[tokio::test]
async fn a_refused_document_leaves_the_collection_unconverted() {
    let db = open_test_db().await;
    seed(&db).await;
    sql(
        &db,
        "INSERT INTO notes (id, body) VALUES ('n2', 'no title here')",
    )
    .await;

    db.execute_sql(
        "CONVERT COLLECTION notes TO strict (id TEXT NOT NULL PRIMARY KEY, title TEXT NOT NULL)",
        &[],
    )
    .await
    .expect_err("a document without the NOT NULL title must refuse the conversion");

    for id in ["n1", "n2"] {
        assert!(
            db.document_get("notes", id)
                .await
                .expect("document_get")
                .is_some(),
            "document {id} must still be a document"
        );
    }
}

#[tokio::test]
async fn a_converted_collection_stays_text_searchable() {
    let db = open_test_db().await;
    seed(&db).await;

    sql(
        &db,
        "CONVERT COLLECTION notes TO strict (id TEXT NOT NULL PRIMARY KEY, title TEXT)",
    )
    .await;

    let hits = db
        .text_search("notes", "", "rust", 10, TextSearchParams::default(), None)
        .await
        .expect("text_search");
    let ids: Vec<String> = hits.into_iter().map(|r| r.id).collect();
    assert_eq!(ids, vec!["n1"]);
}

/// The hits for query `{1: 1.0}` in `notes.terms`.
async fn sparse_hits(db: &NodeDbLite<PagedbStorageMem>) -> Vec<(String, f32)> {
    db.sparse_search("notes", "terms", &[(1, 1.0)], 10)
        .await
        .expect("sparse_search")
}

#[tokio::test]
async fn sparse_entries_follow_the_rows_through_each_conversion() {
    let db = open_test_db().await;
    sql(&db, "CREATE COLLECTION notes").await;
    sql(
        &db,
        "INSERT INTO notes (id, terms) VALUES ('n1', '{1: 2.0}')",
    )
    .await;
    db.sparse_insert("notes", "terms", "ghost", &[(1, 9.0)])
        .await
        .expect("explicit entry of an id with no row");

    sql(
        &db,
        "CONVERT COLLECTION notes TO strict (id TEXT NOT NULL PRIMARY KEY, terms TEXT)",
    )
    .await;
    // The index keys a strict row by its storage identity. A sparse search
    // answers the row's primary-key id, as a text search does.
    assert_eq!(
        sparse_hits(&db).await,
        vec![("n1".to_string(), 2.0)],
        "the strict row answers its primary-key id, and the explicit entry left"
    );
    // A strict write of the row replaces the converted entry only when both
    // use the same stored key. With a different key, two entries remain.
    sql(&db, "UPDATE notes SET terms = '{1: 5.0}' WHERE id = 'n1'").await;
    assert_eq!(
        sparse_hits(&db).await,
        vec![("n1".to_string(), 5.0)],
        "the strict write replaced the converted entry"
    );

    sql(&db, "CONVERT COLLECTION notes TO document").await;
    let hits = sparse_hits(&db).await;
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_ne!(hits[0].0, "n1", "the document has a new id");
    assert_eq!(hits[0].1, 5.0);
    assert!(
        db.document_get("notes", &hits[0].0)
            .await
            .expect("document_get")
            .is_some(),
        "the entry names the converted document"
    );

    sql(
        &db,
        "CONVERT COLLECTION notes TO columnar (id TEXT NOT NULL PRIMARY KEY, terms TEXT)",
    )
    .await;
    let columnar = sparse_hits(&db).await;
    assert_eq!(columnar.len(), 1, "{columnar:?}");
    assert_eq!(
        columnar,
        vec![("n1".to_string(), 5.0)],
        "the columnar row answers its primary-key id"
    );
}
