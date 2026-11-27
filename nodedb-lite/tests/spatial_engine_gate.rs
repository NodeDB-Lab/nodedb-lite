//! Gate tests for the spatial engine in NodeDB Lite.
//!
//! Covers:
//! - Insert geometry → bbox query returns expected subset.
//! - OGC predicates (point-in-polygon, intersects, contains, bbox) via the
//!   `nodedb_spatial::predicates` API applied to known geometries.
//! - Persistence round-trip: insert, flush, drop, reopen with the same
//!   on-disk path, query returns identical results (no rebuild from CRDT).
//! - SRID-tagged geometries: a projected index, a mixed-SRID refusal, and
//!   `ST_3DDWithin` over Z, each through SQL.

use nodedb_client::NodeDb;
use nodedb_lite::storage::engine::StorageEngine;
use nodedb_lite::{Encryption, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};
use nodedb_spatial::predicates::{contains::st_contains, intersects::st_intersects};
use nodedb_types::BoundingBox;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::geometry::{Geometry, Ordinates, Srid, SridGeometry};
use nodedb_types::value::Value;

// ── Helpers ───────────────────────────────────────────────────────────────────

const COLLECTION: &str = "places";
const FIELD: &str = "location";

/// Five points across the globe.
///
/// - "london"     (  -0.1,  51.5)  — Europe
/// - "new_york"   ( -74.0,  40.7)  — Americas
/// - "tokyo"      ( 139.7,  35.7)  — Asia
/// - "sydney"     ( 151.2, -33.9)  — Australia
/// - "nairobi"    (  36.8,  -1.3)  — Africa
fn sample_points() -> Vec<(&'static str, SridGeometry)> {
    vec![
        ("london", wgs84(-0.1278, 51.5074)),
        ("new_york", wgs84(-74.0060, 40.7128)),
        ("tokyo", wgs84(139.6917, 35.6895)),
        ("sydney", wgs84(151.2093, -33.8688)),
        ("nairobi", wgs84(36.8219, -1.2921)),
    ]
}

fn wgs84(lng: f64, lat: f64) -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(lng, lat))
}

/// Bounding box covering only the European region (roughly).
fn europe_bbox() -> BoundingBox {
    BoundingBox::new(-30.0, 30.0, 40.0, 72.0)
}

/// Bounding box covering Europe + Asia (northern hemisphere wide).
fn eurasia_bbox() -> BoundingBox {
    BoundingBox::new(-30.0, 0.0, 180.0, 72.0)
}

/// A polygon enclosing Western Europe (approximate).
fn western_europe_polygon() -> Geometry {
    Geometry::polygon(vec![vec![
        [-25.0, 35.0],
        [30.0, 35.0],
        [30.0, 65.0],
        [-25.0, 65.0],
        [-25.0, 35.0], // closed
    ]])
}

async fn open_in_memory() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory()
        .await
        .expect("open in-memory storage");
    NodeDbLite::open(storage).await.expect("open NodeDbLite")
}

// ── Test 1: Insert 5 points — bbox query returns expected subset ──────────────

#[tokio::test]
async fn bbox_query_returns_expected_subset() {
    let db = open_in_memory().await;

    for (id, geom) in sample_points() {
        db.spatial_insert(COLLECTION, FIELD, id, &geom)
            .await
            .expect("spatial_insert");
    }

    // Europe bbox should include only "london".
    let europe_results = db.spatial_search_bbox(COLLECTION, FIELD, &europe_bbox());
    assert_eq!(
        europe_results.len(),
        1,
        "expected exactly 1 hit in Europe bbox, got {}: {:?}",
        europe_results.len(),
        europe_results,
    );

    // Eurasia bbox should include "london" and "tokyo".
    let eurasia_results = db.spatial_search_bbox(COLLECTION, FIELD, &eurasia_bbox());
    assert_eq!(
        eurasia_results.len(),
        2,
        "expected 2 hits in Eurasia bbox, got {}: {:?}",
        eurasia_results.len(),
        eurasia_results,
    );

    // Global bbox should return all 5.
    let global_bbox = BoundingBox::new(-180.0, -90.0, 180.0, 90.0);
    let global_results = db.spatial_search_bbox(COLLECTION, FIELD, &global_bbox);
    assert_eq!(
        global_results.len(),
        5,
        "expected all 5 points in global bbox, got {}",
        global_results.len(),
    );
}

// ── Test 2: OGC predicates (point-in-polygon, intersects, contains) ───────────

#[tokio::test]
async fn ogc_predicates_point_in_polygon() {
    let _db = open_in_memory().await;
    let poly = western_europe_polygon();

    // london is inside western Europe polygon.
    let london = Geometry::point(-0.1278, 51.5074);
    assert!(
        st_contains(&poly, &london),
        "expected London to be inside western_europe_polygon"
    );

    // tokyo is outside.
    let tokyo = Geometry::point(139.6917, 35.6895);
    assert!(
        !st_contains(&poly, &tokyo),
        "expected Tokyo to be outside western_europe_polygon"
    );
}

#[tokio::test]
async fn ogc_predicates_intersects() {
    let _db = open_in_memory().await;

    let poly_a = western_europe_polygon();
    // A polygon covering eastern Europe — overlaps with poly_a.
    let poly_b = Geometry::polygon(vec![vec![
        [10.0, 35.0],
        [50.0, 35.0],
        [50.0, 65.0],
        [10.0, 65.0],
        [10.0, 35.0],
    ]]);

    assert!(
        st_intersects(&poly_a, &poly_b),
        "overlapping polygons should intersect"
    );

    // A polygon in the southern hemisphere should not intersect western Europe.
    let southern = Geometry::polygon(vec![vec![
        [-20.0, -60.0],
        [20.0, -60.0],
        [20.0, -20.0],
        [-20.0, -20.0],
        [-20.0, -60.0],
    ]]);

    assert!(
        !st_intersects(&poly_a, &southern),
        "non-overlapping polygons should not intersect"
    );
}

#[tokio::test]
async fn ogc_predicates_contains() {
    let _db = open_in_memory().await;

    let outer = western_europe_polygon();

    // A smaller polygon fully inside outer.
    let inner = Geometry::polygon(vec![vec![
        [-5.0, 40.0],
        [10.0, 40.0],
        [10.0, 55.0],
        [-5.0, 55.0],
        [-5.0, 40.0],
    ]]);

    assert!(
        st_contains(&outer, &inner),
        "outer polygon should contain inner polygon"
    );

    // A polygon that straddles the outer boundary should not be contained.
    let straddling = Geometry::polygon(vec![vec![
        [25.0, 35.0],
        [45.0, 35.0],
        [45.0, 55.0],
        [25.0, 55.0],
        [25.0, 35.0],
    ]]);

    assert!(
        !st_contains(&outer, &straddling),
        "straddling polygon should not be fully contained"
    );
}

// ── Test 3: Persistence round-trip ───────────────────────────────────────────

#[tokio::test]
async fn spatial_index_persists_across_restart() {
    let dir = tempfile::tempdir().expect("create tempdir");
    let path = dir.path().join("spatial_test.db");

    let pre_restart_ids: Vec<u64>;

    // ── First open: insert points, query, flush, drop ────────────────────────
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open storage");
        let db = NodeDbLite::open(storage).await.expect("open NodeDbLite");

        for (id, geom) in sample_points() {
            db.spatial_insert(COLLECTION, FIELD, id, &geom)
                .await
                .expect("spatial_insert");
        }

        // Confirm query works before flush.
        let results_before = db.spatial_search_bbox(
            COLLECTION,
            FIELD,
            &BoundingBox::new(-180.0, -90.0, 180.0, 90.0),
        );
        assert_eq!(results_before.len(), 5, "expected 5 results before flush");

        pre_restart_ids = results_before.iter().map(|e| e.id).collect();

        db.flush().await.expect("flush");
        db.shutdown().await;
        // db dropped here, releasing file lock.
    }

    // Sanity: Namespace::Spatial must have entries after flush.
    {
        use nodedb_types::Namespace;
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("storage for count check");
        let spatial_count = storage
            .count(Namespace::Spatial)
            .await
            .expect("spatial count");
        assert!(
            spatial_count > 0,
            "Namespace::Spatial should have entries after flush, got 0"
        );
    }

    // ── Second open: reopen, query, assert identical results ─────────────────
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("reopen storage");
        let db = NodeDbLite::open(storage).await.expect("reopen NodeDbLite");

        let results_after = db.spatial_search_bbox(
            COLLECTION,
            FIELD,
            &BoundingBox::new(-180.0, -90.0, 180.0, 90.0),
        );

        assert_eq!(
            results_after.len(),
            5,
            "expected 5 results after restart, got {}",
            results_after.len()
        );

        let mut post_ids: Vec<u64> = results_after.iter().map(|e| e.id).collect();
        let mut pre_sorted = pre_restart_ids.clone();
        post_ids.sort_unstable();
        pre_sorted.sort_unstable();

        assert_eq!(
            pre_sorted, post_ids,
            "entry IDs must be identical after restart"
        );

        // Bounding-box subset query must still work after restart.
        let europe_after = db.spatial_search_bbox(COLLECTION, FIELD, &europe_bbox());
        assert_eq!(
            europe_after.len(),
            1,
            "Europe bbox should return 1 result after restart"
        );
    }
}

// ── Test 4: Upsert semantics survive a round-trip ────────────────────────────

#[tokio::test]
async fn upsert_and_delete_after_restart() {
    let dir = tempfile::tempdir().expect("create tempdir");
    let path = dir.path().join("spatial_upsert.db");

    // Insert "london", flush, reopen, upsert "london" to a new position,
    // verify old position no longer returns and new position does.
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open storage");
        let db = NodeDbLite::open(storage).await.expect("open db");
        db.spatial_insert(COLLECTION, FIELD, "london", &wgs84(-0.1278, 51.5074))
            .await
            .expect("spatial_insert");
        db.flush().await.expect("flush");
        db.shutdown().await;
    }

    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("reopen storage");
        let db = NodeDbLite::open(storage).await.expect("reopen db");

        // Upsert london to a totally different location (south Atlantic).
        db.spatial_insert(COLLECTION, FIELD, "london", &wgs84(-25.0, -40.0))
            .await
            .expect("spatial_insert");

        // Old European position should no longer be found.
        let europe = db.spatial_search_bbox(COLLECTION, FIELD, &europe_bbox());
        assert!(
            europe.is_empty(),
            "after upsert, old European position should be gone"
        );

        // New southern-Atlantic position should be found.
        let south_atlantic = BoundingBox::new(-30.0, -50.0, -20.0, -30.0);
        let south = db.spatial_search_bbox(COLLECTION, FIELD, &south_atlantic);
        assert_eq!(
            south.len(),
            1,
            "upserted position should appear in south-atlantic bbox"
        );
    }
}

// ── Test 4b: Writes after the last flush survive a restart ──────────────────

#[tokio::test]
async fn spatial_writes_without_a_flush_survive_a_restart() {
    let dir = tempfile::tempdir().expect("create tempdir");
    let path = dir.path().join("spatial_unflushed.db");
    let config = nodedb_lite::LiteConfig {
        auto_flush_ms: 0,
        ..nodedb_lite::LiteConfig::default()
    };

    // One flushed entry, then an upsert, an insert and a delete that no
    // flush covers.
    {
        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .expect("open storage");
        let db = NodeDbLite::open_with_config(storage, config.clone())
            .await
            .expect("open db");
        db.spatial_insert(COLLECTION, FIELD, "london", &wgs84(-0.1278, 51.5074))
            .await
            .expect("spatial_insert");
        db.spatial_insert(COLLECTION, FIELD, "tokyo", &wgs84(139.6917, 35.6895))
            .await
            .expect("spatial_insert");
        db.flush().await.expect("flush");
        db.spatial_insert(COLLECTION, FIELD, "london", &wgs84(-25.0, -40.0))
            .await
            .expect("upsert");
        db.spatial_insert(COLLECTION, FIELD, "nairobi", &wgs84(36.8219, -1.2921))
            .await
            .expect("insert");
        db.spatial_delete(COLLECTION, FIELD, "tokyo")
            .await
            .expect("delete");
        db.shutdown().await;
    }

    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("reopen storage");
    let db = NodeDbLite::open_with_config(storage, config)
        .await
        .expect("reopen db");
    let everywhere = BoundingBox::new(-180.0, -90.0, 180.0, 90.0);
    assert_eq!(
        db.spatial_search_bbox(COLLECTION, FIELD, &everywhere).len(),
        2,
        "london and nairobi remain, tokyo is deleted"
    );
    assert!(
        db.spatial_search_bbox(COLLECTION, FIELD, &europe_bbox())
            .is_empty(),
        "the upsert moved london out of Europe"
    );
    let south_atlantic = BoundingBox::new(-30.0, -50.0, -20.0, -30.0);
    assert_eq!(
        db.spatial_search_bbox(COLLECTION, FIELD, &south_atlantic)
            .len(),
        1
    );
}

// ── Test 5: SRID-tagged geometries through SQL ───────────────────────────────

const SITES: &str = "sites";

/// EPSG:32648, WGS 84 / UTM zone 48N, in metres.
const UTM_48N: u32 = 32648;

fn utm(x: f64, y: f64, z: f64) -> SridGeometry {
    SridGeometry::with_ordinates(
        Srid::new(UTM_48N).expect("valid code"),
        Geometry::point(x, y),
        Ordinates::new(Some(vec![z]), None),
    )
    .expect("one Z per coordinate")
}

/// Store `geom` in a document and index it, the way an app writes a site.
async fn put_site(db: &NodeDbLite<PagedbStorageMem>, id: &str, geom: SridGeometry) {
    let mut doc = Document::new(id);
    doc.set(FIELD, Value::Geometry(geom.clone()));
    db.document_put(SITES, doc).await.expect("document_put");
    db.spatial_insert(SITES, FIELD, id, &geom)
        .await
        .expect("spatial_insert");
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

/// `ST_3DDWithin` counts the Z gap: a point 30 m away in plan and 40 m up
/// lies 50 m away. `ST_DWithin` measures the plan distance only. The same
/// rows Origin returns for the same writes.
#[tokio::test]
async fn st_3ddwithin_counts_z_in_a_projected_srid() {
    let db = open_in_memory().await;
    put_site(&db, "level", utm(500_030.0, 0.0, 40.0)).await;
    put_site(&db, "high", utm(500_030.0, 0.0, 400.0)).await;
    put_site(&db, "far", utm(510_000.0, 0.0, 0.0)).await;
    let q = "ST_GeomFromText('POINT Z (500000 0 0)', 32648)";

    let three_d = format!("SELECT id FROM {SITES} WHERE ST_3DDWithin({FIELD}, {q}, 50.5)");
    assert_eq!(ids(&db, &three_d).await, ["level"]);
    let plan = format!("SELECT id FROM {SITES} WHERE ST_DWithin({FIELD}, {q}, 50.5)");
    assert_eq!(ids(&db, &plan).await, ["high", "level"]);
}

/// The first entry fixes the index SRID. A write or a query in another SRID
/// is refused with a data exception, and the index keeps its entries.
#[tokio::test]
async fn a_second_srid_in_one_index_is_refused() {
    let db = open_in_memory().await;
    put_site(&db, "a", utm(500_000.0, 0.0, 0.0)).await;

    let err = db
        .spatial_insert(SITES, FIELD, "b", &wgs84(105.0, 0.0))
        .await
        .expect_err("a WGS 84 point in a UTM index is refused");
    assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION, "{err}");

    let wgs84_query = format!(
        "SELECT id FROM {SITES} WHERE ST_DWithin({FIELD}, \
         '{{\"type\":\"Point\",\"coordinates\":[105.0,0.0]}}', 10)"
    );
    let err = db
        .execute_sql(&wgs84_query, &[])
        .await
        .expect_err("a WGS 84 query on a UTM index is refused");
    assert_eq!(err.code(), ErrorCode::DATA_EXCEPTION, "{err}");

    let utm_query = format!(
        "SELECT id FROM {SITES} WHERE \
         ST_DWithin({FIELD}, ST_GeomFromText('POINT (500000 0)', 32648), 1)"
    );
    assert_eq!(ids(&db, &utm_query).await, ["a"]);
}
