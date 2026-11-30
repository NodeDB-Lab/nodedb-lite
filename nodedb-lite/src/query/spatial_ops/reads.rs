// SPDX-License-Identifier: Apache-2.0
//! Spatial read operations: Scan with OGC predicate refinement.

use nodedb_physical::physical_plan::SpatialPredicate;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_spatial::Metric;
use nodedb_spatial::predicates::{st_contains, st_intersects, st_within};
use std::collections::HashMap;

use nodedb_columnar::VersionCut;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::{BoundingBox, Surrogate, SurrogateBitmap, SystemTimeScope};

use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;
use crate::query::document_ops::history_reads::{HistoryCut, documents_at};
use crate::query::engine::LiteQueryEngine;
use crate::query::search_cut::{body_at, search_cut};
use crate::storage::engine::StorageEngine;

/// Parameters for `SpatialOp::Scan`.
pub struct ScanParams {
    pub collection: String,
    pub field: String,
    pub predicate: SpatialPredicate,
    pub query_geometry: SridGeometry,
    pub distance_meters: f64,
    pub attribute_filters: Vec<u8>,
    pub limit: usize,
    pub projection: Vec<String>,
    pub rls_filters: Vec<u8>,
    pub prefilter: Option<SurrogateBitmap>,
    /// The system time the scan reads at.
    pub system_time: SystemTimeScope,
}

/// The R-tree search box of `predicate`: the query box, widened to cover
/// every point within `distance_meters` for the distance predicates.
fn search_bbox(
    predicate: SpatialPredicate,
    query_bbox: BoundingBox,
    distance_meters: f64,
    metric: &Metric,
) -> BoundingBox {
    match predicate {
        SpatialPredicate::DWithin => metric.widen(&query_bbox, distance_meters),
        SpatialPredicate::DWithin3D => metric.widen(&query_bbox, metric.reach_3d(distance_meters)),
        SpatialPredicate::Contains | SpatialPredicate::Intersects | SpatialPredicate::Within => {
            query_bbox
        }
    }
}

/// Apply `predicate` to a stored geometry, as Origin applies it.
///
/// The stored and query geometries must share an SRID, else `MixedSrid`.
/// `metric` is that SRID's metric: `ST_DWithin` measures geodesic metres
/// in a geographic CRS and grid metres in a projected one. `ST_3DDWithin`
/// adds Z in metres. `Contains` and `Within` take the stored geometry in
/// the position SQL names first. An EMPTY operand matches nothing.
fn apply_predicate(
    predicate: SpatialPredicate,
    query: &SridGeometry,
    doc: &SridGeometry,
    distance_meters: f64,
    metric: &Metric,
    index: (&str, &str),
) -> Result<bool, LiteError> {
    if query.srid != doc.srid {
        return Err(LiteError::MixedSrid {
            collection: index.0.to_string(),
            field: index.1.to_string(),
            index_srid: doc.srid.code(),
            row_srid: query.srid.code(),
        });
    }
    let (q, d) = (query.geometry(), doc.geometry());
    Ok(match predicate {
        SpatialPredicate::DWithin => metric.dwithin(q, d, distance_meters),
        SpatialPredicate::DWithin3D => metric.dwithin_3d(query, doc, distance_meters),
        SpatialPredicate::Contains => st_contains(d, q),
        SpatialPredicate::Intersects => st_intersects(q, d),
        SpatialPredicate::Within => st_within(d, q),
    })
}

/// The candidate rows of a spatial scan, each `(doc_id, fields)`.
///
/// With an R-tree on `field`, the candidates are the rows whose entry meets
/// `bbox`. A field with no R-tree yields every row, and the predicate
/// refines them, as Origin's full scan does. A read at ordinal `cut` takes
/// each row's entry and body visible there.
///
/// A query in an SRID other than the index's is refused before the scan.
async fn candidate_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    field: &str,
    query_geometry: &SridGeometry,
    bbox: &BoundingBox,
    cut: Option<i64>,
) -> Result<Vec<(String, HashMap<String, Value>)>, LiteError> {
    let indexed: Option<Vec<String>> = {
        let spatial = engine.spatial.lock().map_err(|_| LiteError::LockPoisoned)?;
        spatial.check_srid(collection, field, query_geometry.srid)?;
        if !spatial.has_tree(collection, field) {
            None
        } else {
            Some(match cut {
                Some(at) => spatial.search_at(collection, field, bbox, at),
                None => spatial
                    .search(collection, field, bbox)
                    .into_iter()
                    .filter_map(|e| spatial.doc_id_for_entry(e.id).map(str::to_string))
                    .collect(),
            })
        }
    };
    match (indexed, cut) {
        (Some(ids), None) => {
            let crdt = crate::engine::crdt::crdt_view_for_collection(&engine.crdt, collection)?;
            ids.into_iter()
                .filter_map(|id| {
                    let row = crdt.read(collection, &id)?;
                    Some(loro_value_to_document(&id, &row).map(|doc| (id, doc.fields)))
                })
                .collect()
        }
        (Some(ids), Some(at)) => {
            let mut rows = Vec::with_capacity(ids.len());
            for id in ids {
                if let Some(fields) =
                    body_at(&*engine.storage, Some(&*engine.strict), collection, &id, at).await?
                {
                    rows.push((id, fields));
                }
            }
            Ok(rows)
        }
        (None, None) => {
            let crdt = crate::engine::crdt::crdt_view_for_collection(&engine.crdt, collection)?;
            crdt.list_ids(collection)
                .into_iter()
                .filter_map(|id| {
                    let row = crdt.read(collection, &id)?;
                    Some(loro_value_to_document(&id, &row).map(|doc| (id, doc.fields)))
                })
                .collect()
        }
        (None, Some(at)) => {
            let cut = HistoryCut {
                cut: VersionCut::At(at),
                valid_at_ms: None,
            };
            documents_at(engine, collection, cut).await
        }
    }
}

/// Execute a spatial scan: candidate generation → prefilter → OGC
/// refinement → attribute filters → RLS → projection + limit.
///
/// Fails with `MixedSrid` when the query SRID differs from the index SRID
/// or a stored geometry's SRID. No implicit transform runs. A read at a
/// cut answers as [`search_cut`] decides.
pub async fn spatial_scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    params: ScanParams,
) -> Result<QueryResult, LiteError> {
    let ScanParams {
        collection,
        field,
        predicate,
        query_geometry,
        distance_meters,
        attribute_filters,
        limit,
        projection,
        rls_filters,
        prefilter,
        system_time,
    } = params;

    // The search box is in the query SRID's space, widened by the distance
    // predicates' reach. The CRS context memoizes in a `RefCell`, so no await
    // holds it.
    let (metric, bbox) = {
        let crs = engine.crs_context();
        let metric = Metric::resolve(&crs, query_geometry.srid)?;
        let bbox = search_bbox(
            predicate,
            query_geometry.bbox(&crs)?,
            distance_meters,
            &metric,
        );
        (metric, bbox)
    };

    // Decode attribute filters (empty bytes → no filters).
    let attr_filters: Vec<ScanFilter> = if attribute_filters.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(&attribute_filters).map_err(|e| LiteError::Serialization {
            detail: format!("decode attribute_filters: {e}"),
        })?
    };

    // Decode RLS filters.
    let rls: Vec<ScanFilter> = if rls_filters.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(&rls_filters).map_err(|e| LiteError::Serialization {
            detail: format!("decode rls_filters: {e}"),
        })?
    };

    let cut = search_cut(engine, "spatial scan", &collection, system_time).await?;
    let candidates =
        candidate_rows(engine, &collection, &field, &query_geometry, &bbox, cut).await?;

    let crs = engine.crs_context();
    let mut rows: Vec<Vec<Value>> = Vec::new();

    for (doc_id, fields) in candidates {
        // Parse surrogate from doc_id string.
        // Non-numeric doc_id — surrogate was not assigned via SpatialOp::Insert.
        // Fall back to treating the doc_id as surrogate 0 for prefilter purposes.
        let surrogate_val: u32 = doc_id.parse::<u32>().unwrap_or_default();
        let surrogate = Surrogate(surrogate_val);

        // Apply cross-engine prefilter bitmap.
        if let Some(ref pf) = prefilter
            && !pf.contains(surrogate)
        {
            continue;
        }

        // OGC predicate refinement against the stored geometry, in any
        // stored form. A field with no geometry matches nothing.
        let Some(candidate_geom) = fields
            .get(&field)
            .map(|v| SridGeometry::from_value(v, &crs))
            .transpose()?
            .flatten()
        else {
            continue;
        };
        if !apply_predicate(
            predicate,
            &query_geometry,
            &candidate_geom,
            distance_meters,
            &metric,
            (collection.as_str(), field.as_str()),
        )? {
            continue;
        }

        // Build a Value::Object from the document fields for filter evaluation.
        let doc_value = Value::Object(fields.clone());

        // Apply attribute filters.
        if !ScanFilter::all_match_value(&attr_filters, &doc_value, &crs)? {
            continue;
        }

        // Apply RLS filters.
        if !ScanFilter::all_match_value(&rls, &doc_value, &crs)? {
            continue;
        }

        // Build result row applying projection.
        let row = if projection.is_empty() {
            // Return id + full document.
            let msgpack =
                zerompk::to_msgpack_vec(&doc_value).map_err(|e| LiteError::Serialization {
                    detail: format!("serialize spatial doc: {e}"),
                })?;
            vec![Value::String(doc_id), Value::Bytes(msgpack)]
        } else {
            projection
                .iter()
                .map(|col| {
                    if col == "id" || col == "_id" {
                        Value::String(doc_id.clone())
                    } else {
                        fields.get(col).cloned().unwrap_or(Value::Null)
                    }
                })
                .collect()
        };
        rows.push(row);

        if rows.len() >= limit && limit > 0 {
            break;
        }
    }

    let columns = if projection.is_empty() {
        vec!["id".to_string(), "data".to_string()]
    } else {
        projection
    };

    Ok(QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    })
}

#[cfg(test)]
mod tests {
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
}
