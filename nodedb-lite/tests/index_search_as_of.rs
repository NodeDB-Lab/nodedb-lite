// SPDX-License-Identifier: Apache-2.0

//! Index searches at a past system-time cut.
//!
//! A vector search, a spatial scan, and a LATERAL top-k read the rows
//! visible at `AS OF SYSTEM TIME`: a row written after the cut stays out,
//! and a row deleted after the cut comes back. A collection that is not
//! bitemporal keeps no history, so a cut on it is refused. A spatial scan
//! on a field with no R-tree scans every row, as Origin does.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use nodedb_client::NodeDb;
use nodedb_lite::{NodeDbLite, PagedbStorageMem};
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::value::Value;

async fn open_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after the epoch")
        .as_millis() as i64
}

/// A millisecond cut with writes before it and writes after it apart.
async fn cut_between() -> i64 {
    tokio::time::sleep(Duration::from_millis(5)).await;
    let cut = now_ms();
    tokio::time::sleep(Duration::from_millis(5)).await;
    cut
}

async fn put(
    db: &NodeDbLite<PagedbStorageMem>,
    collection: &str,
    id: &str,
    fields: &[(&str, Value)],
) {
    let mut doc = Document::new(id);
    for (name, value) in fields {
        doc.set(*name, value.clone());
    }
    db.document_put(collection, doc)
        .await
        .expect("document_put");
}

async fn ids(db: &NodeDbLite<PagedbStorageMem>, sql: &str) -> Vec<String> {
    let result = db
        .execute_sql(sql, &[])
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

fn geojson(x: f64, y: f64) -> Value {
    Value::String(format!("{{\"type\":\"Point\",\"coordinates\":[{x},{y}]}}"))
}

fn vector_sql(collection: &str, as_of: &str) -> String {
    format!(
        "SELECT id FROM {collection} ORDER BY vector_distance(emb, ARRAY[1.0, 0.0]) LIMIT 5 {as_of}"
    )
}

fn spatial_sql(collection: &str, as_of: &str) -> String {
    format!(
        "SELECT id FROM {collection} WHERE ST_DWithin(loc, \
         '{{\"type\":\"Point\",\"coordinates\":[1.0,1.0]}}', 100000) {as_of}"
    )
}

#[tokio::test]
async fn vector_search_at_a_cut_reads_the_nodes_visible_there() {
    let db = open_db().await;
    db.execute_sql("CREATE COLLECTION vt WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    put(&db, "vt", "gone", &[("tag", Value::String("x".into()))]).await;
    db.vector_insert_field("vt", "emb", "gone", &[1.0, 0.0], None)
        .await
        .expect("vector");
    let cut = cut_between().await;
    put(&db, "vt", "late", &[("tag", Value::String("y".into()))]).await;
    db.vector_insert_field("vt", "emb", "late", &[1.0, 0.1], None)
        .await
        .expect("vector");
    db.vector_delete_field("vt", "emb", "gone")
        .await
        .expect("vector delete");
    db.document_delete("vt", "gone").await.expect("delete");

    assert_eq!(ids(&db, &vector_sql("vt", "")).await, ["late"]);
    let at_cut = vector_sql("vt", &format!("AS OF SYSTEM TIME {cut}"));
    assert_eq!(ids(&db, &at_cut).await, ["gone"]);
}

#[tokio::test]
async fn vector_search_at_a_cut_on_a_plain_collection_is_unsupported() {
    let db = open_db().await;
    db.vector_insert_field("vp", "emb", "a", &[1.0, 0.0], None)
        .await
        .expect("vector");
    let err = db
        .execute_sql(&vector_sql("vp", "AS OF SYSTEM TIME 1000"), &[])
        .await
        .expect_err("a plain collection keeps no history");
    assert_eq!(err.code(), ErrorCode::SQL_NOT_ENABLED, "{err}");
}

#[tokio::test]
async fn spatial_scan_at_a_cut_reads_the_entries_visible_there() {
    let db = open_db().await;
    db.execute_sql("CREATE COLLECTION st WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    let point = |x: f64| SridGeometry::wgs84(Geometry::point(x, 1.0));
    put(&db, "st", "gone", &[("loc", geojson(1.0, 1.0))]).await;
    db.spatial_insert("st", "loc", "gone", &point(1.0))
        .await
        .expect("index");
    let cut = cut_between().await;
    put(&db, "st", "late", &[("loc", geojson(1.01, 1.0))]).await;
    db.spatial_insert("st", "loc", "late", &point(1.01))
        .await
        .expect("index");
    db.spatial_delete("st", "loc", "gone")
        .await
        .expect("unindex");
    db.document_delete("st", "gone").await.expect("delete");

    assert_eq!(ids(&db, &spatial_sql("st", "")).await, ["late"]);
    let at_cut = spatial_sql("st", &format!("AS OF SYSTEM TIME {cut}"));
    assert_eq!(ids(&db, &at_cut).await, ["gone"]);
}

/// With no R-tree on the field, the scan reads every row and the predicate
/// refines them, at the current state and at a cut.
#[tokio::test]
async fn spatial_scan_without_an_rtree_scans_every_row() {
    let db = open_db().await;
    db.execute_sql("CREATE COLLECTION nt WITH (bitemporal=true)", &[])
        .await
        .expect("create");
    put(&db, "nt", "near", &[("loc", geojson(1.0, 1.0))]).await;
    put(&db, "nt", "far", &[("loc", geojson(90.0, 1.0))]).await;
    let cut = cut_between().await;
    put(&db, "nt", "late", &[("loc", geojson(1.0, 1.01))]).await;

    assert_eq!(ids(&db, &spatial_sql("nt", "")).await, ["late", "near"]);
    let at_cut = spatial_sql("nt", &format!("AS OF SYSTEM TIME {cut}"));
    assert_eq!(ids(&db, &at_cut).await, ["near"]);
}

/// The inner side of a LATERAL top-k reads the statement's cut: an event
/// written after the cut stays out.
#[tokio::test]
async fn lateral_top_k_inner_side_reads_the_cut() {
    let db = open_db().await;
    for ddl in [
        "CREATE COLLECTION asof_users WITH (bitemporal=true)",
        "CREATE COLLECTION asof_events WITH (bitemporal=true)",
    ] {
        db.execute_sql(ddl, &[]).await.expect("create");
    }
    put(
        &db,
        "asof_users",
        "u1",
        &[("created_at", Value::Integer(0))],
    )
    .await;
    put(
        &db,
        "asof_events",
        "before",
        &[
            ("user_id", Value::String("u1".into())),
            ("score", Value::Integer(1)),
        ],
    )
    .await;
    let cut = cut_between().await;
    put(
        &db,
        "asof_events",
        "after",
        &[
            ("user_id", Value::String("u1".into())),
            ("score", Value::Integer(2)),
        ],
    )
    .await;

    let top_k = |as_of: &str| {
        format!(
            "SELECT u.id FROM asof_users u, LATERAL (\
                 SELECT e.id FROM asof_events e WHERE e.user_id = u.id \
                 ORDER BY e.score DESC LIMIT 5\
             ) best {as_of}"
        )
    };
    let current = db.execute_sql(&top_k(""), &[]).await.expect("current");
    assert_eq!(current.rows.len(), 2, "the current state holds both events");
    let at_cut = db
        .execute_sql(&top_k(&format!("AS OF SYSTEM TIME {cut}")), &[])
        .await
        .expect("at the cut");
    assert_eq!(at_cut.rows.len(), 1, "the event after the cut stays out");

    let err = db
        .execute_sql(&top_k("AS OF SYSTEM TIME NULL"), &[])
        .await
        .expect_err("a top-k reads one state");
    assert!(err.to_string().contains("AS OF SYSTEM TIME NULL"), "{err}");
}
