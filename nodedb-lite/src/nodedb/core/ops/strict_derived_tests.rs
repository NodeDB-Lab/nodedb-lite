// SPDX-License-Identifier: Apache-2.0

//! Every strict SQL write keeps the R-tree entries and vector nodes of its
//! rows in step, in the batch that writes the rows.
//!
//! A GEOMETRY column derives an R-tree entry and a VECTOR column derives a
//! node of its index, both keyed by the row's storage id. An insert adds
//! them. An update or upsert moves them. A delete removes them. A block
//! publishes them at COMMIT, and a ROLLBACK leaves none. A reopen rebuilds
//! them from the batch. Origin indexes the GEOMETRY columns of each synced
//! strict row itself, so no derived entry queues a spatial sync entry.

use std::path::Path;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_types::BoundingBox;
use nodedb_types::value::Value;

use crate::engine::vector::VectorIndexKey;
use crate::storage::engine::StorageEngine;
use crate::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

const PLACES: &str = "places";

const CREATE: &str = "CREATE COLLECTION places \
    (id BIGINT NOT NULL PRIMARY KEY, loc GEOMETRY, emb VECTOR(2)) \
    WITH storage = 'strict'";

async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
}

async fn open_places() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    sql(&db, CREATE).await;
    db
}

async fn open_on_disk(path: &Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open(storage).await.expect("open db")
}

/// A GeoJSON point literal for SQL.
fn point(x: f64, y: f64) -> String {
    format!("'{{\"type\":\"Point\",\"coordinates\":[{x:.1},{y:.1}]}}'")
}

fn insert(id: i64, x: f64, y: f64, emb: &str) -> String {
    format!(
        "INSERT INTO {PLACES} (id, loc, emb) VALUES ({id}, {}, ARRAY[{emb}])",
        point(x, y)
    )
}

fn storage_id<S: StorageEngine>(db: &NodeDbLite<S>, id: i64) -> String {
    db.strict
        .storage_id_for_key(PLACES, &Value::Integer(id))
        .expect("storage id")
}

/// The storage ids of the R-tree entries near `(x, y)`.
fn spatial_hits<S: StorageEngine>(db: &NodeDbLite<S>, x: f64, y: f64) -> Vec<String> {
    let spatial = db.spatial.lock().expect("spatial lock");
    let bbox = BoundingBox::new(x - 1.0, y - 1.0, x + 1.0, y + 1.0);
    spatial
        .search(PLACES, "loc", &bbox)
        .into_iter()
        .filter_map(|entry| spatial.doc_id_for_entry(entry.id).map(str::to_string))
        .collect()
}

/// The storage id and distance of every live node of the `emb` index,
/// nearest to `query` first.
fn nearest<S: StorageEngine>(db: &NodeDbLite<S>, query: &[f32]) -> Vec<(String, f32)> {
    let key = VectorIndexKey::new(PLACES, "emb");
    let indices = db.vector_state.hnsw_indices.lock().expect("hnsw lock");
    let Some(index) = indices.get(&key) else {
        return Vec::new();
    };
    let ids = db.vector_state.vector_id_map.lock().expect("id map lock");
    index
        .search(query, 10, 64)
        .expect("search")
        .into_iter()
        .filter_map(|hit| {
            ids.doc_id(&key, hit.id)
                .map(|id| (id.to_owned(), hit.distance))
        })
        .collect()
}

/// The row's only node sits at `query`.
fn assert_node_at<S: StorageEngine>(db: &NodeDbLite<S>, query: &[f32], id: &str) {
    let hits = nearest(db, query);
    assert_eq!(hits.len(), 1, "one live node: {hits:?}");
    assert_eq!(hits[0].0, id);
    assert!(hits[0].1 < 1e-4, "the node sits at the query: {hits:?}");
}

#[tokio::test]
async fn sql_insert_indexes_the_rows_geometry_and_vector() {
    let db = open_places().await;
    sql(&db, &insert(1, 10.0, 20.0, "1.0, 0.0")).await;
    let id = storage_id(&db, 1);
    assert_eq!(spatial_hits(&db, 10.0, 20.0), vec![id.clone()]);
    assert_node_at(&db, &[1.0, 0.0], &id);
}

#[tokio::test]
async fn sql_update_moves_then_clears_the_rows_geometry_and_vector() {
    let db = open_places().await;
    sql(&db, &insert(1, 10.0, 20.0, "1.0, 0.0")).await;
    sql(
        &db,
        &format!(
            "UPDATE {PLACES} SET loc = {}, emb = ARRAY[0.0, 1.0] WHERE id = 1",
            point(50.0, 60.0)
        ),
    )
    .await;
    let id = storage_id(&db, 1);
    assert!(
        spatial_hits(&db, 10.0, 20.0).is_empty(),
        "the old entry is gone"
    );
    assert_eq!(spatial_hits(&db, 50.0, 60.0), vec![id.clone()]);
    assert_node_at(&db, &[0.0, 1.0], &id);

    sql(
        &db,
        &format!("UPDATE {PLACES} SET loc = NULL, emb = NULL WHERE id = 1"),
    )
    .await;
    assert!(spatial_hits(&db, 50.0, 60.0).is_empty());
    assert!(nearest(&db, &[0.0, 1.0]).is_empty(), "the node left");
}

#[tokio::test]
async fn sql_delete_removes_the_rows_geometry_and_vector() {
    let db = open_places().await;
    sql(&db, &insert(1, 10.0, 20.0, "1.0, 0.0")).await;
    sql(&db, &insert(2, 30.0, 30.0, "0.0, 1.0")).await;
    sql(&db, &format!("DELETE FROM {PLACES} WHERE id = 1")).await;
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    let kept = storage_id(&db, 2);
    assert_eq!(spatial_hits(&db, 30.0, 30.0), vec![kept.clone()]);
    let hits = nearest(&db, &[1.0, 0.0]);
    assert_eq!(hits.len(), 1, "only the kept row's node lives: {hits:?}");
    assert_eq!(hits[0].0, kept);
}

#[tokio::test]
async fn sql_upsert_and_on_conflict_move_the_rows_geometry_and_vector() {
    let db = open_places().await;
    sql(
        &db,
        &format!(
            "UPSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[1.0, 0.0])",
            point(10.0, 20.0)
        ),
    )
    .await;
    let id = storage_id(&db, 1);
    assert_eq!(spatial_hits(&db, 10.0, 20.0), vec![id.clone()]);
    assert_node_at(&db, &[1.0, 0.0], &id);

    sql(
        &db,
        &format!(
            "UPSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[0.0, 1.0])",
            point(50.0, 60.0)
        ),
    )
    .await;
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    assert_eq!(spatial_hits(&db, 50.0, 60.0), vec![id.clone()]);
    assert_node_at(&db, &[0.0, 1.0], &id);

    sql(
        &db,
        &format!(
            "INSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[1.0, 1.0]) \
             ON CONFLICT (id) DO UPDATE SET loc = EXCLUDED.loc, emb = EXCLUDED.emb",
            point(-30.0, -40.0)
        ),
    )
    .await;
    assert!(spatial_hits(&db, 50.0, 60.0).is_empty());
    assert_eq!(spatial_hits(&db, -30.0, -40.0), vec![id.clone()]);
    assert_node_at(&db, &[1.0, 1.0], &id);
}

#[tokio::test]
async fn a_block_publishes_its_rows_entries_at_commit() {
    let db = open_places().await;
    sql(&db, &insert(2, 30.0, 30.0, "0.5, 0.5")).await;
    let mut session = db.session();
    for statement in [
        "BEGIN".to_owned(),
        insert(1, 10.0, 20.0, "1.0, 0.0"),
        format!(
            "UPDATE {PLACES} SET loc = {}, emb = ARRAY[0.0, 1.0] WHERE id = 1",
            point(50.0, 60.0)
        ),
        format!("DELETE FROM {PLACES} WHERE id = 2"),
    ] {
        session
            .execute_sql(&statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    assert!(
        spatial_hits(&db, 50.0, 60.0).is_empty(),
        "an open block publishes nothing"
    );
    assert_eq!(spatial_hits(&db, 30.0, 30.0).len(), 1);

    session.execute_sql("COMMIT", &[]).await.expect("commit");
    let id = storage_id(&db, 1);
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    assert_eq!(spatial_hits(&db, 50.0, 60.0), vec![id.clone()]);
    assert!(
        spatial_hits(&db, 30.0, 30.0).is_empty(),
        "the deleted row's entry left"
    );
    assert_node_at(&db, &[0.0, 1.0], &id);
}

#[tokio::test]
async fn a_block_truncate_drops_the_entries_staged_before_it() {
    let db = open_places().await;
    let mut session = db.session();
    for statement in [
        "BEGIN".to_owned(),
        insert(1, 10.0, 20.0, "1.0, 0.0"),
        format!("TRUNCATE {PLACES}"),
        insert(1, 10.0, 20.0, "1.0, 0.0"),
        "COMMIT".to_owned(),
    ] {
        session
            .execute_sql(&statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    let id = storage_id(&db, 1);
    assert_eq!(
        spatial_hits(&db, 10.0, 20.0),
        vec![id.clone()],
        "the row written after the truncate keeps its entry"
    );
    assert_node_at(&db, &[1.0, 0.0], &id);
}

#[tokio::test]
async fn a_rolled_back_block_leaves_no_entry() {
    let db = open_places().await;
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    session
        .execute_sql(&insert(1, 10.0, 20.0, "1.0, 0.0"), &[])
        .await
        .expect("insert");
    session
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("rollback");
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    assert!(nearest(&db, &[1.0, 0.0]).is_empty());
}

/// Every strict write path queues no spatial sync entry for the row's
/// GEOMETRY column: Origin indexes the synced row itself.
#[tokio::test]
async fn derived_entries_queue_no_spatial_sync_entry() {
    let db = open_places().await;
    sql(&db, &insert(1, 1.0, 1.0, "1.0, 0.0")).await;
    sql(
        &db,
        &format!("UPDATE {PLACES} SET loc = {} WHERE id = 1", point(3.0, 3.0)),
    )
    .await;
    let mut session = db.session();
    for statement in [
        "BEGIN".to_owned(),
        insert(2, 4.0, 4.0, "0.0, 1.0"),
        format!("DELETE FROM {PLACES} WHERE id = 1"),
        "COMMIT".to_owned(),
    ] {
        session
            .execute_sql(&statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    sql(&db, &format!("DELETE FROM {PLACES} WHERE id = 2")).await;
    let queue = db
        .spatial_outbound
        .as_ref()
        .expect("sync keeps a spatial queue");
    assert_eq!(queue.pending_insert_count().await.expect("inserts"), 0);
    assert_eq!(queue.pending_delete_count().await.expect("deletes"), 0);
}

/// A reopen rebuilds the R-tree and the vector index from what the strict
/// writes committed: the entry at the updated point, and no entry of a
/// deleted row.
#[tokio::test(flavor = "multi_thread")]
async fn a_reopen_keeps_the_entries_the_writes_left() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("strict-derived.pagedb");
    {
        let db = open_on_disk(&path).await;
        sql(&db, CREATE).await;
        sql(&db, &insert(1, 10.0, 20.0, "1.0, 0.0")).await;
        sql(&db, &insert(2, 30.0, 30.0, "0.0, 1.0")).await;
        sql(
            &db,
            &format!(
                "UPDATE {PLACES} SET loc = {}, emb = ARRAY[0.5, 0.5] WHERE id = 1",
                point(50.0, 60.0)
            ),
        )
        .await;
        sql(&db, &format!("DELETE FROM {PLACES} WHERE id = 2")).await;
        db.shutdown().await;
    }
    let db = open_on_disk(&path).await;
    let id = storage_id(&db, 1);
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    assert!(spatial_hits(&db, 30.0, 30.0).is_empty());
    assert_eq!(spatial_hits(&db, 50.0, 60.0), vec![id.clone()]);
    assert_node_at(&db, &[0.5, 0.5], &id);
    db.shutdown().await;
}
