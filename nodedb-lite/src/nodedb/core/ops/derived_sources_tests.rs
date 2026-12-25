// SPDX-License-Identifier: Apache-2.0

//! The R-tree entries and vector nodes of the columnar rows a CONVERT, an
//! HTAP view and a physical plan write, and the spatial sync entries of a
//! strict truncate.
//!
//! Each columnar row derives its entries in the batch that writes it. A
//! physical row write inside a transaction batch stages into the batch's
//! block. A strict row's GEOMETRY entry is Origin's to derive, so no strict
//! truncate queues a spatial delete.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_physical::physical_plan::columnar::ColumnarInsertIntent;
use nodedb_physical::physical_plan::document::types::UpdateValue;
use nodedb_physical::physical_plan::{ColumnarOp, GraphOp, PhysicalPlan};
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::document::Document;
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::value::Value;
use nodedb_types::{
    BoundingBox, DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope,
};

use crate::engine::vector::VectorIndexKey;
use crate::{NodeDbLite, PagedbStorageMem};

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn sql(db: &NodeDbLite<PagedbStorageMem>, statement: &str) {
    db.execute_sql(statement, &[])
        .await
        .unwrap_or_else(|error| panic!("{statement}: {error}"));
}

fn geometry(x: f64, y: f64) -> Value {
    Value::Geometry(SridGeometry::wgs84(Geometry::point(x, y)))
}

/// A GeoJSON point, as a physical payload carries it.
fn geojson(x: f64, y: f64) -> Value {
    Value::String(format!(
        "{{\"type\":\"Point\",\"coordinates\":[{x:.1},{y:.1}]}}"
    ))
}

fn vector(x: f64, y: f64) -> Value {
    Value::Array(vec![Value::Float(x), Value::Float(y)])
}

fn columnar_id(db: &NodeDbLite<PagedbStorageMem>, collection: &str, id: i64) -> String {
    db.columnar
        .storage_id_for_key(collection, &[Value::Integer(id)])
        .expect("storage id")
}

/// The storage ids of the `loc` R-tree entries of `collection` near `(x, y)`.
fn spatial_hits(
    db: &NodeDbLite<PagedbStorageMem>,
    collection: &str,
    x: f64,
    y: f64,
) -> Vec<String> {
    let spatial = db.spatial.lock().expect("spatial lock");
    let bbox = BoundingBox::new(x - 1.0, y - 1.0, x + 1.0, y + 1.0);
    spatial
        .search(collection, "loc", &bbox)
        .into_iter()
        .filter_map(|entry| spatial.doc_id_for_entry(entry.id).map(str::to_string))
        .collect()
}

/// The storage id and distance of every live node of the `emb` index of
/// `collection`, nearest to `query` first.
fn nearest(
    db: &NodeDbLite<PagedbStorageMem>,
    collection: &str,
    query: &[f32],
) -> Vec<(String, f32)> {
    let key = VectorIndexKey::new(collection, "emb");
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

#[tokio::test]
async fn converted_rows_are_found_by_spatial_and_vector_search() {
    let db = open().await;
    for (doc_id, id, x, emb) in [("a", 1, 10.0, [1.0, 0.0]), ("b", 2, 50.0, [0.0, 1.0])] {
        let mut doc = Document::new(doc_id);
        doc.set("id", Value::Integer(id));
        doc.set("loc", geometry(x, x));
        doc.set("emb", vector(emb[0], emb[1]));
        db.document_put("conv", doc).await.expect("document");
    }
    sql(
        &db,
        "CONVERT COLLECTION conv TO columnar \
         (id BIGINT NOT NULL PRIMARY KEY, loc GEOMETRY, emb VECTOR(2))",
    )
    .await;
    let first = columnar_id(&db, "conv", 1);
    let second = columnar_id(&db, "conv", 2);
    assert_eq!(spatial_hits(&db, "conv", 10.0, 10.0), vec![first.clone()]);
    assert_eq!(spatial_hits(&db, "conv", 50.0, 50.0), vec![second.clone()]);
    let hits = nearest(&db, "conv", &[1.0, 0.0]);
    assert_eq!(hits.len(), 2, "every converted row has a node: {hits:?}");
    assert_eq!(hits[0].0, first);
    assert!(hits[0].1 < 1e-4, "{hits:?}");
    assert_eq!(nearest(&db, "conv", &[0.0, 1.0])[0].0, second);
}

#[tokio::test]
async fn an_htap_view_row_is_found_by_spatial_search() {
    let db = open().await;
    sql(
        &db,
        "CREATE COLLECTION src (id BIGINT NOT NULL PRIMARY KEY, loc GEOMETRY) \
         WITH storage = 'strict'",
    )
    .await;
    sql(&db, "CREATE MATERIALIZED VIEW src_view FROM src").await;
    db.strict_insert("src", &[Value::Integer(1), geometry(10.0, 20.0)])
        .await
        .expect("insert");
    let id = columnar_id(&db, "src_view", 1);
    assert_eq!(spatial_hits(&db, "src_view", 10.0, 20.0), vec![id]);

    assert!(
        db.strict_delete("src", &Value::Integer(1))
            .await
            .expect("delete")
    );
    assert!(
        spatial_hits(&db, "src_view", 10.0, 20.0).is_empty(),
        "the view row's entry leaves with it"
    );
}

const SPOTS: &str = "spots";

/// A columnar collection with rows 2 and 3, each with a geometry and a vector.
async fn open_spots() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let db = open().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
        ColumnDef::nullable("emb", ColumnType::Vector(2)),
    ])
    .expect("schema");
    db.columnar
        .create_collection(SPOTS, schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    for (id, x, emb) in [(2, 30.0, [0.0, 1.0]), (3, 70.0, [1.0, 1.0])] {
        db.columnar_insert(
            SPOTS,
            &[Value::Integer(id), geometry(x, x), vector(emb[0], emb[1])],
        )
        .await
        .expect("seed");
    }
    db
}

fn spots() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, SPOTS)
}

fn id_filter(id: i64) -> Vec<u8> {
    let filter = ScanFilter {
        field: "id".into(),
        op: FilterOp::Eq,
        value: Value::Integer(id),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter")
}

fn insert_plan(id: i64, x: f64, emb: [f64; 2]) -> PhysicalPlan {
    let row: HashMap<String, Value> = HashMap::from([
        ("id".to_string(), Value::Integer(id)),
        ("loc".to_string(), geojson(x, x)),
        ("emb".to_string(), vector(emb[0], emb[1])),
    ]);
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: spots(),
        payload: zerompk::to_msgpack_vec(&Value::Object(row)).expect("encode row"),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn move_plan(id: i64, x: f64) -> PhysicalPlan {
    let loc = nodedb_types::value_to_msgpack(&geometry(x, x)).expect("encode geometry");
    PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: spots(),
        filters: id_filter(id),
        updates: vec![("loc".to_string(), UpdateValue::Literal(loc))],
        assigns_key: false,
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn delete_plan(id: i64) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: spots(),
        filters: id_filter(id),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    })
}

/// An edge write that fails: its source id is empty.
fn failing_plan() -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "g"),
        src_id: String::new(),
        label: "LINK".into(),
        dst_id: "c".into(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::ZERO,
        dst_surrogate: Surrogate::ZERO,
        valid_from_ms: None,
        valid_until_ms: None,
    })
}

/// A physical insert, update and delete in one transaction batch stage
/// into its block. Its COMMIT publishes every row with its entries.
#[tokio::test]
async fn a_physical_row_write_in_a_batch_commits_with_the_block() {
    let db = open_spots().await;
    crate::query::txn::batch::run(
        &db.query_engine,
        None,
        &[
            insert_plan(1, 10.0, [1.0, 0.0]),
            move_plan(2, 50.0),
            delete_plan(3),
        ],
    )
    .await
    .expect("batch");

    let (first, second) = (columnar_id(&db, SPOTS, 1), columnar_id(&db, SPOTS, 2));
    assert_eq!(db.columnar.live_row_count(SPOTS).expect("count"), 2);
    assert_eq!(spatial_hits(&db, SPOTS, 10.0, 10.0), vec![first.clone()]);
    assert!(
        spatial_hits(&db, SPOTS, 30.0, 30.0).is_empty(),
        "row 2 moved"
    );
    assert_eq!(spatial_hits(&db, SPOTS, 50.0, 50.0), vec![second]);
    assert!(
        spatial_hits(&db, SPOTS, 70.0, 70.0).is_empty(),
        "row 3 ended"
    );
    let hits = nearest(&db, SPOTS, &[1.0, 0.0]);
    assert_eq!(hits.len(), 2, "row 3's node left: {hits:?}");
    assert_eq!(hits[0].0, first);
}

/// A batch whose later plan fails rolls back every physical row write it
/// staged: no row, no entry and no node lands, and the earlier rows stay.
#[tokio::test]
async fn a_failed_batch_rolls_back_its_physical_row_writes() {
    let db = open_spots().await;
    let failed = crate::query::txn::batch::run(
        &db.query_engine,
        None,
        &[
            insert_plan(1, 10.0, [1.0, 0.0]),
            move_plan(2, 50.0),
            delete_plan(3),
            failing_plan(),
        ],
    )
    .await;
    assert!(failed.is_err(), "the bad edge fails the batch");

    assert_eq!(db.columnar.live_row_count(SPOTS).expect("count"), 2);
    assert!(spatial_hits(&db, SPOTS, 10.0, 10.0).is_empty());
    assert!(spatial_hits(&db, SPOTS, 50.0, 50.0).is_empty());
    assert_eq!(
        spatial_hits(&db, SPOTS, 30.0, 30.0),
        vec![columnar_id(&db, SPOTS, 2)]
    );
    assert_eq!(
        spatial_hits(&db, SPOTS, 70.0, 70.0),
        vec![columnar_id(&db, SPOTS, 3)]
    );
    let hits = nearest(&db, SPOTS, &[0.0, 1.0]);
    assert_eq!(hits.len(), 2, "no node landed and none left: {hits:?}");
    assert_eq!(hits[0].0, columnar_id(&db, SPOTS, 2));
    assert!(hits[0].1 < 1e-4, "row 2 keeps its node: {hits:?}");

    // The batch released its admission.
    db.columnar_insert(SPOTS, &[Value::Integer(4), Value::Null, Value::Null])
        .await
        .expect("a later write");
}

/// A strict TRUNCATE queues no spatial delete for the R-tree entries of its
/// GEOMETRY column, inside a block or on its own. Origin derives those
/// entries from the rows it holds. A direct spatial write still queues.
#[tokio::test]
async fn a_strict_truncate_queues_no_spatial_delete() {
    let db = open().await;
    sql(
        &db,
        "CREATE COLLECTION sites (id BIGINT NOT NULL PRIMARY KEY, loc GEOMETRY) \
         WITH storage = 'strict'",
    )
    .await;
    let insert = |id: i64| {
        let db = Arc::clone(&db);
        async move {
            db.strict_insert("sites", &[Value::Integer(id), geometry(id as f64, 0.0)])
                .await
                .expect("insert");
        }
    };
    let queue = db
        .spatial_outbound
        .as_ref()
        .expect("sync keeps a spatial queue");

    insert(1).await;
    insert(2).await;
    assert_eq!(queue.pending_insert_count().await.expect("inserts"), 0);
    sql(&db, "TRUNCATE sites").await;
    assert!(spatial_hits(&db, "sites", 1.0, 0.0).is_empty());
    assert_eq!(queue.pending_delete_count().await.expect("deletes"), 0);

    insert(3).await;
    insert(4).await;
    let mut session = db.session();
    for statement in ["BEGIN", "TRUNCATE sites", "COMMIT"] {
        session
            .execute_sql(statement, &[])
            .await
            .unwrap_or_else(|error| panic!("{statement}: {error}"));
    }
    assert!(spatial_hits(&db, "sites", 3.0, 0.0).is_empty());
    assert_eq!(
        queue.pending_delete_count().await.expect("deletes"),
        0,
        "a block truncate queues none either"
    );

    db.spatial_insert(
        "sites",
        "extra",
        "x",
        &SridGeometry::wgs84(Geometry::point(9.0, 9.0)),
    )
    .await
    .expect("spatial insert");
    assert_eq!(
        queue.pending_insert_count().await.expect("inserts"),
        1,
        "a direct spatial write on another field queues its entry"
    );
}
