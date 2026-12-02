// SPDX-License-Identifier: Apache-2.0
use nodedb_crs::CrsContext;
use nodedb_types::BoundingBox;
use nodedb_types::geometry::{Geometry, Ordinates, Srid};

use super::*;
use crate::engine::spatial::SpatialIndexManager;

fn manager() -> SpatialIndexManager {
    let governor = crate::query::engine::test_governor();
    SpatialIndexManager::new(crate::query::engine::test_scoped_memory(
        &governor,
        nodedb_mem::EngineId::Spatial,
    ))
}

fn put(mgr: &mut SpatialIndexManager, id: &str, x: f64, y: f64) {
    let g = SridGeometry::wgs84(Geometry::point(x, y));
    let ordinal = crate::runtime::next_system_ordinal(
        crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
    );
    mgr.index_document("col", "geom", id, &g, &CrsContext::builtin_only(), ordinal)
        .expect("a WGS 84 point indexes");
}

fn metric(code: u32) -> Metric {
    let srid = Srid::new(code).expect("valid code");
    Metric::resolve(&CrsContext::builtin_only(), srid).expect("builtin CRS")
}

#[test]
fn dwithin_bbox_expansion() {
    // DWithin widens the search box by the geodesic reach.
    let mut mgr = manager();
    put(&mut mgr, "1", 10.0, 20.0);
    put(&mut mgr, "2", 50.0, 50.0);

    let query_bbox = BoundingBox::from_point(10.5, 20.5);
    let bbox = search_bbox(
        SpatialPredicate::DWithin,
        query_bbox,
        100_000.0,
        &metric(4326),
    );
    let hits = mgr.search("col", "geom", &bbox);
    assert_eq!(hits.len(), 1, "only the point within 100 km is a candidate");
}

/// `ST_3DDWithin` counts the Z gap: 30 m apart in plan and 40 m in Z is
/// 50 m. `ST_DWithin` sees the 30 m plan gap only.
#[test]
fn dwithin_3d_counts_z() {
    let srid = Srid::new(32618).expect("valid code");
    let at = |x: f64, z: f64| {
        SridGeometry::with_ordinates(
            srid,
            Geometry::point(x, 0.0),
            Ordinates::new(Some(vec![z]), None),
        )
        .expect("one Z per coordinate")
    };
    let (a, b) = (at(0.0, 0.0), at(30.0, 40.0));
    let m = metric(32618);
    let within = |predicate, d: f64| {
        apply_predicate(predicate, &a, &b, d, &m, ("col", "geom")).expect("one SRID")
    };
    assert!(within(SpatialPredicate::DWithin3D, 50.0));
    assert!(!within(SpatialPredicate::DWithin3D, 49.9));
    assert!(within(SpatialPredicate::DWithin, 30.0));

    let reach = search_bbox(
        SpatialPredicate::DWithin3D,
        BoundingBox::from_point(0.0, 0.0),
        50.0,
        &m,
    );
    assert!(reach.max_lng >= 50.0, "{reach:?}");
}

/// A stored geometry in another SRID than the query's is refused, not
/// skipped. No implicit transform runs.
#[test]
fn a_mixed_srid_pair_is_refused() {
    let q = SridGeometry::wgs84(Geometry::point(0.0, 0.0));
    let d = SridGeometry::new(Srid::new(32650).expect("valid"), Geometry::point(0.0, 0.0));
    let err = apply_predicate(
        SpatialPredicate::Intersects,
        &q,
        &d,
        0.0,
        &metric(4326),
        ("col", "geom"),
    )
    .expect_err("two SRIDs are refused");
    assert!(
        matches!(
            err,
            LiteError::MixedSrid {
                index_srid: 32650,
                row_srid: 4326,
                ..
            }
        ),
        "{err:?}"
    );
}

/// `ST_Contains(loc, q)` asks whether the stored geometry contains the
/// query, as on Origin.
#[test]
fn contains_tests_the_stored_geometry() {
    let zone = SridGeometry::wgs84(Geometry::polygon(vec![vec![
        [0.0, 0.0],
        [10.0, 0.0],
        [10.0, 10.0],
        [0.0, 10.0],
        [0.0, 0.0],
    ]]));
    let point = SridGeometry::wgs84(Geometry::point(5.0, 5.0));
    let m = metric(4326);
    let apply = |p, q: &SridGeometry, d: &SridGeometry| {
        apply_predicate(p, q, d, 0.0, &m, ("col", "geom")).expect("one SRID")
    };
    assert!(apply(SpatialPredicate::Contains, &point, &zone));
    assert!(!apply(SpatialPredicate::Contains, &zone, &point));
    assert!(apply(SpatialPredicate::Within, &zone, &point));
}

#[test]
fn intersects_bbox() {
    let mut mgr = manager();
    put(&mut mgr, "3", 5.0, 5.0);
    put(&mut mgr, "4", 90.0, 80.0);

    // Query bbox covers only the first point.
    let bbox = BoundingBox::new(0.0, 0.0, 10.0, 10.0);
    let hits = mgr.search("col", "geom", &bbox);
    assert_eq!(hits.len(), 1);

    // Resolve doc_id via entry_to_doc inverse map.
    let entry_id = hits[0].id;
    let doc_id = mgr.doc_id_for_entry(entry_id).unwrap();
    assert_eq!(doc_id, "3");
}
