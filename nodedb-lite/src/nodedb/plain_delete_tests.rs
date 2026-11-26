// SPDX-License-Identifier: Apache-2.0
//! A vector merge onto an id a plain-collection delete removed.
//!
//! A plain delete removes the CRDT row and keeps no history, so the merge
//! writes a new live row. Its index entries and unique-check value agree with
//! that row before and after a reopen.

use super::vector_checkpoint_storage::ControlledStorage;
use crate::{LiteConfig, NodeDbLite, nodedb::LockExt};
use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::value::Value;
use std::sync::Arc;

async fn open(storage: &ControlledStorage) -> Arc<NodeDbLite<ControlledStorage>> {
    let config = LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    };
    NodeDbLite::open_with_config(storage.clone(), config)
        .await
        .unwrap()
}

fn tagged(id: &str, tag: &str) -> Document {
    let mut doc = Document::new(id);
    doc.set("tag", Value::String(tag.into()));
    doc
}

async fn ids(db: &NodeDbLite<ControlledStorage>, sql: &str) -> Vec<String> {
    let result = db
        .execute_sql(sql, &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let mut ids: Vec<String> = result
        .rows
        .iter()
        .map(|row| match row.first() {
            Some(Value::String(id)) => id.clone(),
            other => panic!("{sql}: id column is {other:?}"),
        })
        .collect();
    ids.sort();
    ids
}

/// Put `d1`, index `tag` uniquely, then delete `d1`.
async fn deleted_row(db: &NodeDbLite<ControlledStorage>) {
    db.document_put("plain", tagged("d1", "x")).await.unwrap();
    db.execute_sql("CREATE UNIQUE INDEX idx_tag ON plain (tag)", &[])
        .await
        .unwrap();
    db.document_delete("plain", "d1").await.unwrap();
    assert!(db.crdt.lock_or_recover().read("plain", "d1").is_none());
}

/// The merge wrote a live `d1`: reads, the index and the unique check all see it.
async fn merged_row_is_live(db: &NodeDbLite<ControlledStorage>) {
    assert!(db.document_get("plain", "d1").await.unwrap().is_some());
    assert_eq!(
        ids(db, "SELECT id FROM plain WHERE tag = 'x'").await,
        vec!["d1"]
    );
    assert!(
        db.document_put("plain", tagged("d2", "x")).await.is_err(),
        "the unique index counts the merged row"
    );
    assert_eq!(
        ids(db, "SELECT id FROM plain WHERE tag = 'x'").await,
        vec!["d1"]
    );
}

#[tokio::test]
async fn merge_after_plain_delete_is_live_without_reopen() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    deleted_row(&db).await;
    db.vector_insert("plain", "d1", &[1.0, 0.0], Some(tagged("d1", "x")))
        .await
        .unwrap();
    merged_row_is_live(&db).await;
    db.shutdown().await;
}

#[tokio::test]
async fn merge_after_plain_delete_and_reopen_is_live() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    deleted_row(&db).await;
    db.flush().await.unwrap();
    db.shutdown().await;
    drop(db);

    let db = open(&storage).await;
    db.vector_insert("plain", "d1", &[1.0, 0.0], Some(tagged("d1", "x")))
        .await
        .unwrap();
    merged_row_is_live(&db).await;
    db.shutdown().await;
}
