// SPDX-License-Identifier: Apache-2.0

//! Every columnar SQL write keeps the R-tree entries and vector nodes of its
//! rows in step, in the batch that writes the rows.
//!
//! A GEOMETRY column derives an R-tree entry and a VECTOR column derives a
//! node of its index, both keyed by the row's storage id. An insert adds
//! them. An update or upsert moves them. A block publishes them at COMMIT,
//! and a ROLLBACK leaves none. Origin indexes the GEOMETRY columns of each
//! synced columnar row itself, so no derived entry queues a spatial sync
//! entry.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_types::BoundingBox;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::value::Value;

use crate::engine::vector::VectorIndexKey;
use crate::{NodeDbLite, PagedbStorageMem};

const PLACES: &str = "places";

async fn open_places() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let db = NodeDbLite::open(storage).await.expect("open");
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
        ColumnDef::nullable("emb", ColumnType::Vector(2)),
    ])
    .expect("schema");
    db.columnar
        .create_collection(PLACES, schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    db
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
}

/// A GeoJSON point literal for SQL.
fn point(x: f64, y: f64) -> String {
    format!("'{{\"type\":\"Point\",\"coordinates\":[{x:.1},{y:.1}]}}'")
}

fn storage_id(db: &NodeDbLite<PagedbStorageMem>, id: i64) -> String {
    db.columnar
        .storage_id_for_key(PLACES, &[Value::Integer(id)])
        .expect("storage id")
}

/// The storage ids of the R-tree entries near `(x, y)`.
fn spatial_hits(db: &NodeDbLite<PagedbStorageMem>, x: f64, y: f64) -> Vec<String> {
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
fn nearest(db: &NodeDbLite<PagedbStorageMem>, query: &[f32]) -> Vec<(String, f32)> {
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
fn assert_node_at(db: &NodeDbLite<PagedbStorageMem>, query: &[f32], id: &str) {
    let hits = nearest(db, query);
    assert_eq!(hits.len(), 1, "one live node: {hits:?}");
    assert_eq!(hits[0].0, id);
    assert!(hits[0].1 < 1e-4, "the node sits at the query: {hits:?}");
}

/// The row's only node sits away from `query`.
fn assert_node_away(db: &NodeDbLite<PagedbStorageMem>, query: &[f32]) {
    let hits = nearest(db, query);
    assert_eq!(hits.len(), 1, "one live node: {hits:?}");
    assert!(hits[0].1 > 0.1, "the node left the query: {hits:?}");
}

#[tokio::test]
async fn sql_insert_indexes_the_rows_geometry_and_vector() {
    let db = open_places().await;
    sql(
        &db,
        &format!(
            "INSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[1.0, 0.0])",
            point(10.0, 20.0)
        ),
    )
    .await;
    let id = storage_id(&db, 1);
    assert_eq!(spatial_hits(&db, 10.0, 20.0), vec![id.clone()]);
    assert_node_at(&db, &[1.0, 0.0], &id);
}

#[tokio::test]
async fn sql_update_moves_the_rows_geometry_and_vector() {
    let db = open_places().await;
    sql(
        &db,
        &format!(
            "INSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[1.0, 0.0])",
            point(10.0, 20.0)
        ),
    )
    .await;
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
    assert_node_away(&db, &[1.0, 0.0]);

    // An update that clears both columns leaves no entry and no node.
    sql(
        &db,
        &format!("UPDATE {PLACES} SET loc = NULL, emb = NULL WHERE id = 1"),
    )
    .await;
    assert!(spatial_hits(&db, 50.0, 60.0).is_empty());
    assert!(nearest(&db, &[0.0, 1.0]).is_empty(), "the node left");
}

#[tokio::test]
async fn sql_upsert_moves_the_rows_geometry_and_vector() {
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
    let mut session = db.session();
    for statement in [
        "BEGIN".to_owned(),
        format!(
            "INSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[1.0, 0.0])",
            point(10.0, 20.0)
        ),
        format!(
            "UPDATE {PLACES} SET loc = {}, emb = ARRAY[0.0, 1.0] WHERE id = 1",
            point(50.0, 60.0)
        ),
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
    assert!(nearest(&db, &[0.0, 1.0]).is_empty());

    session.execute_sql("COMMIT", &[]).await.expect("commit");
    let id = storage_id(&db, 1);
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    assert_eq!(spatial_hits(&db, 50.0, 60.0), vec![id.clone()]);
    assert_node_at(&db, &[0.0, 1.0], &id);
}

#[tokio::test]
async fn a_rolled_back_block_leaves_no_entry() {
    let db = open_places().await;
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    session
        .execute_sql(
            &format!(
                "INSERT INTO {PLACES} (id, loc, emb) VALUES (1, {}, ARRAY[1.0, 0.0])",
                point(10.0, 20.0)
            ),
            &[],
        )
        .await
        .expect("insert");
    session
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("rollback");
    assert!(spatial_hits(&db, 10.0, 20.0).is_empty());
    assert!(nearest(&db, &[1.0, 0.0]).is_empty());
    assert_eq!(db.columnar.live_row_count(PLACES).expect("count"), 0);
}

/// A TRUNCATE ends every row, and every vector node of the rows leaves with
/// them, inside a block or on its own.
#[tokio::test]
async fn a_truncate_removes_the_rows_vector_nodes() {
    let db = open_places().await;
    sql(
        &db,
        &format!("INSERT INTO {PLACES} (id, emb) VALUES (1, ARRAY[1.0, 0.0])"),
    )
    .await;
    let mut session = db.session();
    for statement in [
        "BEGIN".to_owned(),
        format!("INSERT INTO {PLACES} (id, emb) VALUES (2, ARRAY[0.0, 1.0])"),
        format!("TRUNCATE {PLACES}"),
        "COMMIT".to_owned(),
    ] {
        session
            .execute_sql(&statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    assert!(
        nearest(&db, &[1.0, 0.0]).is_empty(),
        "no node outlives its row"
    );

    sql(
        &db,
        &format!("INSERT INTO {PLACES} (id, emb) VALUES (3, ARRAY[1.0, 0.0])"),
    )
    .await;
    assert_eq!(nearest(&db, &[1.0, 0.0]).len(), 1);
    sql(&db, &format!("TRUNCATE {PLACES}")).await;
    assert!(nearest(&db, &[1.0, 0.0]).is_empty());
}

/// Every write path of a columnar row queues no spatial sync entry for the
/// row's GEOMETRY column: Origin indexes the synced row itself. A direct
/// spatial write still queues its entry.
#[tokio::test]
async fn derived_entries_queue_no_spatial_sync_entry() {
    let db = open_places().await;
    db.columnar_insert(
        PLACES,
        &[
            Value::Integer(1),
            Value::Geometry(SridGeometry::wgs84(Geometry::point(1.0, 1.0))),
            Value::Null,
        ],
    )
    .await
    .expect("api insert");
    sql(
        &db,
        &format!(
            "INSERT INTO {PLACES} (id, loc) VALUES (2, {})",
            point(2.0, 2.0)
        ),
    )
    .await;
    sql(
        &db,
        &format!("UPDATE {PLACES} SET loc = {} WHERE id = 2", point(3.0, 3.0)),
    )
    .await;
    sql(&db, &format!("DELETE FROM {PLACES} WHERE id = 1")).await;
    let mut session = db.session();
    for statement in [
        "BEGIN".to_owned(),
        format!(
            "INSERT INTO {PLACES} (id, loc) VALUES (3, {})",
            point(4.0, 4.0)
        ),
        format!("DELETE FROM {PLACES} WHERE id = 2"),
        "COMMIT".to_owned(),
    ] {
        session
            .execute_sql(&statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    sql(&db, &format!("TRUNCATE {PLACES}")).await;
    let queue = db
        .spatial_outbound
        .as_ref()
        .expect("sync keeps a spatial queue");
    assert_eq!(queue.pending_insert_count().await.expect("inserts"), 0);
    assert_eq!(queue.pending_delete_count().await.expect("deletes"), 0);

    db.spatial_insert(
        "sites",
        "loc",
        "a",
        &SridGeometry::wgs84(Geometry::point(5.0, 5.0)),
    )
    .await
    .expect("spatial insert");
    assert_eq!(
        queue.pending_insert_count().await.expect("inserts"),
        1,
        "a direct spatial write queues its entry"
    );
}
