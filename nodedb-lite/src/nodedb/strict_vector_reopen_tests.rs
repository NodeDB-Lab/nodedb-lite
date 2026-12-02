// SPDX-License-Identifier: Apache-2.0
//! A strict row and its VECTOR column commit in one storage batch.
//!
//! Each reopen case flushes once, commits more writes, and drops the handle
//! without a flush. The reopen rebuilds the graph from the committed source
//! rows, so the stored rows and the search agree. The fault case fails that
//! one batch, so neither the row nor its vector appears.

use super::vector_checkpoint_storage::ControlledStorage;
use crate::{LiteConfig, NodeDbLite, engine::vector::VectorIndexKey, nodedb::LockExt};
use nodedb_client::NodeDb;
use nodedb_mem::EngineId;
use nodedb_types::Value;
use std::sync::{Arc, atomic::Ordering};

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

async fn sql(db: &NodeDbLite<ControlledStorage>, statement: &str) {
    db.execute_sql(statement, &[]).await.unwrap();
}

async fn create(db: &NodeDbLite<ControlledStorage>) {
    sql(
        db,
        "CREATE COLLECTION items (
            id BIGINT NOT NULL PRIMARY KEY,
            emb VECTOR(2)
        ) WITH storage = 'strict'",
    )
    .await;
}

/// The id a vector search answers for the row with primary key `id`. The
/// index keys the row by its storage identity, and the search maps it to
/// the primary-key id, which the index never stores.
fn row_id(db: &NodeDbLite<ControlledStorage>, id: i64) -> String {
    let stored = db
        .strict
        .storage_id_for_key("items", &Value::Integer(id))
        .unwrap();
    assert_ne!(stored, id.to_string());
    id.to_string()
}

async fn stored(db: &NodeDbLite<ControlledStorage>, id: i64) -> bool {
    db.strict
        .get("items", &Value::Integer(id))
        .await
        .unwrap()
        .is_some()
}

/// Every hit of a search over the `emb` index, nearest first.
async fn hits(db: &NodeDbLite<ControlledStorage>, query: &[f32]) -> Vec<(String, f32)> {
    db.vector_search_field("items", "emb", query, 10, None)
        .await
        .unwrap()
        .into_iter()
        .map(|hit| (hit.id, hit.distance))
        .collect()
}

async fn hit_ids(db: &NodeDbLite<ControlledStorage>, query: &[f32]) -> Vec<String> {
    let mut ids: Vec<String> = hits(db, query).await.into_iter().map(|hit| hit.0).collect();
    ids.sort();
    ids
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

#[tokio::test]
async fn sql_insert_reopens_without_flush() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    create(&db).await;
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (1, ARRAY[1.0, 0.0])",
    )
    .await;
    db.flush().await.unwrap();
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (2, ARRAY[0.0, 1.0])",
    )
    .await;
    drop(db);

    let db = open(&storage).await;
    assert!(stored(&db, 1).await && stored(&db, 2).await);
    assert_eq!(
        hit_ids(&db, &[0.0, 1.0]).await,
        sorted(vec![row_id(&db, 1), row_id(&db, 2)])
    );
    db.shutdown().await;
}

#[tokio::test]
async fn sql_update_of_the_vector_reopens_without_flush() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    create(&db).await;
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (1, ARRAY[1.0, 0.0])",
    )
    .await;
    db.flush().await.unwrap();
    sql(&db, "UPDATE items SET emb = ARRAY[0.0, 1.0] WHERE id = 1").await;
    drop(db);

    let db = open(&storage).await;
    assert!(stored(&db, 1).await);
    let found = hits(&db, &[0.0, 1.0]).await;
    assert_eq!(found.len(), 1, "one node per row: {found:?}");
    assert_eq!(found[0].0, row_id(&db, 1));
    assert!(
        found[0].1.abs() < 1e-5,
        "the node holds the updated vector: {found:?}"
    );
    db.shutdown().await;
}

#[tokio::test]
async fn sql_delete_reopens_without_flush() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    create(&db).await;
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (1, ARRAY[1.0, 0.0])",
    )
    .await;
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (2, ARRAY[0.0, 1.0])",
    )
    .await;
    db.flush().await.unwrap();
    sql(&db, "DELETE FROM items WHERE id = 1").await;
    drop(db);

    let db = open(&storage).await;
    assert!(!stored(&db, 1).await);
    assert!(stored(&db, 2).await);
    assert_eq!(hit_ids(&db, &[1.0, 0.0]).await, vec![row_id(&db, 2)]);
    db.shutdown().await;
}

#[tokio::test]
async fn api_insert_and_delete_reopen_without_flush() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    create(&db).await;
    let row = |id: i64, x: f64, y: f64| {
        vec![
            Value::Integer(id),
            Value::Array(vec![Value::Float(x), Value::Float(y)]),
        ]
    };
    db.strict_insert("items", &row(1, 1.0, 0.0)).await.unwrap();
    db.flush().await.unwrap();
    db.strict_insert("items", &row(2, 0.0, 1.0)).await.unwrap();
    assert!(db.strict_delete("items", &Value::Integer(1)).await.unwrap());
    drop(db);

    let db = open(&storage).await;
    assert!(!stored(&db, 1).await);
    assert!(stored(&db, 2).await);
    assert_eq!(hit_ids(&db, &[1.0, 0.0]).await, vec![row_id(&db, 2)]);
    db.shutdown().await;
}

#[tokio::test]
async fn a_failed_strict_batch_writes_neither_row_nor_vector() {
    let storage = ControlledStorage::new().await;
    let db = open(&storage).await;
    create(&db).await;
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (1, ARRAY[1.0, 0.0])",
    )
    .await;
    let key = VectorIndexKey::new("items", "emb");
    let bindings = db.vector_state.vector_id_map.lock_or_recover().to_entries();
    let spans = db.vector_state.node_spans.lock_or_recover().to_entries();
    let stamp = db
        .vector_state
        .index_configs
        .lock_or_recover()
        .get(&key)
        .map(|config| config.stamp());
    let vector_memory = db.governor.budget(EngineId::Vector).allocated();

    storage.reject_source_commit.store(true, Ordering::SeqCst);
    let error = db
        .execute_sql(
            "INSERT INTO items (id, emb) VALUES (2, ARRAY[0.0, 1.0])",
            &[],
        )
        .await
        .unwrap_err();
    assert!(
        error.to_string().contains("source commit write error"),
        "{error}"
    );
    assert!(
        !storage.reject_source_commit.load(Ordering::SeqCst),
        "the row batch carries the vector config and reaches the fault"
    );
    assert!(!stored(&db, 2).await, "the refused row is absent");
    assert_eq!(hit_ids(&db, &[0.0, 1.0]).await, vec![row_id(&db, 1)]);
    assert_eq!(
        db.vector_state.vector_id_map.lock_or_recover().to_entries(),
        bindings
    );
    assert_eq!(
        db.vector_state.node_spans.lock_or_recover().to_entries(),
        spans
    );
    assert_eq!(
        db.vector_state
            .index_configs
            .lock_or_recover()
            .get(&key)
            .map(|config| config.stamp()),
        stamp
    );
    assert_eq!(
        db.governor.budget(EngineId::Vector).allocated(),
        vector_memory
    );
    db.fts_state.commits.check_available().unwrap();

    // The same row commits once the fault is gone.
    sql(
        &db,
        "INSERT INTO items (id, emb) VALUES (2, ARRAY[0.0, 1.0])",
    )
    .await;
    assert!(stored(&db, 2).await);
    assert_eq!(
        hit_ids(&db, &[0.0, 1.0]).await,
        sorted(vec![row_id(&db, 1), row_id(&db, 2)])
    );
    db.shutdown().await;
}
