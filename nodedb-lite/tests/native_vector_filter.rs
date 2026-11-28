// SPDX-License-Identifier: Apache-2.0

//! A metadata-filtered vector search over a strict collection judges each
//! hit by its stored row, and answers the row's primary-key id.
//!
//! The vector index keys a strict row by its storage identity, and the row
//! has no CRDT document. So the filter reads the stored row. The search and
//! a transaction's search answer the same hits.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::filter::MetadataFilter;

async fn open_mem() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("SQL {statement:?}: {error}"));
}

async fn seeded() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let db = open_mem().await;
    sql(
        &db,
        "CREATE COLLECTION items (id BIGINT NOT NULL PRIMARY KEY, tag TEXT, emb VECTOR(2)) \
         WITH storage = 'strict'",
    )
    .await;
    sql(
        &db,
        "INSERT INTO items (id, tag, emb) VALUES (1, 'keep', ARRAY[1.0, 0.0]), \
         (2, 'skip', ARRAY[0.9, 0.1]), (3, 'keep', ARRAY[0.0, 1.0])",
    )
    .await;
    db
}

fn ids(hits: &[nodedb_types::result::SearchResult]) -> Vec<&str> {
    hits.iter().map(|hit| hit.id.as_str()).collect()
}

#[tokio::test]
async fn a_filtered_strict_vector_search_judges_the_stored_rows() {
    let db = seeded().await;
    let all = db
        .vector_search_field("items", "emb", &[1.0, 0.0], 10, None)
        .await
        .expect("unfiltered search");
    assert_eq!(ids(&all), ["1", "2", "3"]);

    let keep = MetadataFilter::eq("tag", "keep");
    let kept = db
        .vector_search_field("items", "emb", &[1.0, 0.0], 10, Some(&keep))
        .await
        .expect("filtered search");
    assert_eq!(ids(&kept), ["1", "3"], "only the rows tagged keep pass");
    assert!(
        kept.iter()
            .all(|hit| hit.metadata.get("tag") == Some(&nodedb_types::Value::String("keep".into()))),
        "each hit carries its stored fields: {kept:?}"
    );

    let skip = MetadataFilter::eq("tag", "skip");
    let skipped = db
        .vector_search_field("items", "emb", &[1.0, 0.0], 10, Some(&skip))
        .await
        .expect("filtered search");
    assert_eq!(ids(&skipped), ["2"]);
}

#[tokio::test]
async fn a_transaction_filters_strict_vector_hits_by_the_stored_rows() {
    let db = seeded().await;
    let keep = MetadataFilter::eq("tag", "keep");
    let mut tx = db.begin();
    let kept = tx
        .vector_search_field("items", "emb", &[1.0, 0.0], 10, Some(&keep))
        .await
        .expect("filtered search in the block");
    assert_eq!(ids(&kept), ["1", "3"]);
    tx.rollback().await.expect("rollback");
}
