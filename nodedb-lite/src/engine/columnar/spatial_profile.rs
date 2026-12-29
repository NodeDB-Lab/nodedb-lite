//! Spatial profile helpers for columnar collections.
//!
//! When a columnar collection has `ColumnarProfile::Spatial`, this module
//! provides automatic R-tree indexing and geohash computation for geometry
//! columns on insert.

use nodedb_crs::CrsContext;
use nodedb_types::BboxSpace;
use nodedb_types::columnar::{ColumnType, ColumnarProfile, ColumnarSchema};
use nodedb_types::geometry::{Geometry, SridGeometry};
use nodedb_types::value::Value;

use crate::error::LiteError;

/// Extract geometry value from a row for spatial indexing.
///
/// Returns `(geometry_column_index, geometry)` if found. A stored value is
/// native, a GeoJSON string, or a GeoJSON object. Fails with
/// `DataException` for an SRID `crs` does not define.
pub fn extract_geometry(
    schema: &ColumnarSchema,
    profile: &ColumnarProfile,
    values: &[Value],
    crs: &CrsContext<'_>,
) -> Result<Option<(usize, SridGeometry)>, LiteError> {
    let geom_col_name = match profile {
        ColumnarProfile::Spatial {
            geometry_column, ..
        } => geometry_column.as_str(),
        _ => return Ok(None),
    };

    for (i, col) in schema.columns.iter().enumerate() {
        if !(col.name == geom_col_name || matches!(col.column_type, ColumnType::Geometry)) {
            continue;
        }
        let Some(value) = values.get(i) else {
            return Ok(None);
        };
        if let Some(geom) = SridGeometry::from_value(value, crs)? {
            return Ok(Some((i, geom)));
        }
    }
    Ok(None)
}

/// Compute a geohash string for a Point geometry in a geographic SRID.
///
/// Returns `None` for any other shape, for a projected SRID, and for a
/// non-finite coordinate. A geohash cell is a longitude / latitude cell, so
/// grid coordinates have none. Uses precision 8 (approx 38m × 19m cells).
/// Fails with `DataException` for an SRID `crs` does not define.
pub fn compute_geohash(
    geom: &SridGeometry,
    crs: &CrsContext<'_>,
) -> Result<Option<String>, LiteError> {
    let Geometry::Point { coordinates } = geom.geometry() else {
        return Ok(None);
    };
    if BboxSpace::of(crs, geom.srid)? != BboxSpace::Geographic {
        return Ok(None);
    }
    let [lng, lat] = *coordinates;
    if lng.is_finite() && lat.is_finite() {
        #[cfg(feature = "spatial")]
        {
            Ok(Some(nodedb_spatial::geohash::geohash_encode(lng, lat, 8)))
        }
        #[cfg(not(feature = "spatial"))]
        {
            Err(LiteError::EngineNotCompiled {
                engine: "spatial",
                feature: "spatial",
            })
        }
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::columnar::{ColumnDef, ColumnarProfile, ColumnarSchema};

    use super::*;

    fn spatial_schema() -> (ColumnarSchema, ColumnarProfile) {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("geom", ColumnType::Geometry),
            ColumnDef::nullable("name", ColumnType::String),
        ])
        .expect("valid");
        let profile = ColumnarProfile::Spatial {
            geometry_column: "geom".into(),
            auto_rtree: true,
            auto_geohash: true,
        };
        (schema, profile)
    }

    fn crs() -> CrsContext<'static> {
        CrsContext::builtin_only()
    }

    #[test]
    fn extract_point_geometry() {
        let (schema, profile) = spatial_schema();
        let values = vec![
            Value::Integer(1),
            Value::Geometry(SridGeometry::wgs84(Geometry::Point {
                coordinates: [10.0, 20.0],
            })),
            Value::String("test".into()),
        ];

        let result = extract_geometry(&schema, &profile, &values, &crs()).unwrap();
        assert!(result.is_some());
        let (idx, geom) = result.unwrap();
        assert_eq!(idx, 1);
        assert!(matches!(geom.geometry(), Geometry::Point { .. }));
    }

    #[test]
    fn compute_geohash_for_point() {
        let geom = SridGeometry::wgs84(Geometry::Point {
            coordinates: [-73.9857, 40.7484],
        });
        let hash = compute_geohash(&geom, &crs()).unwrap();
        assert!(hash.is_some());
        assert_eq!(hash.unwrap().len(), 8);
    }

    #[test]
    fn compute_geohash_for_polygon_returns_none() {
        let geom = SridGeometry::wgs84(Geometry::Polygon {
            coordinates: vec![vec![[0.0, 0.0], [1.0, 0.0], [1.0, 1.0], [0.0, 0.0]]],
        });
        assert!(compute_geohash(&geom, &crs()).unwrap().is_none());
    }

    /// Grid coordinates of a projected SRID have no geohash cell.
    #[test]
    fn compute_geohash_for_projected_point_returns_none() {
        let srid = nodedb_types::geometry::Srid::new(32650).unwrap();
        let geom = SridGeometry::new(srid, Geometry::point(500_000.0, 4_000_000.0));
        assert!(compute_geohash(&geom, &crs()).unwrap().is_none());
    }

    #[test]
    fn compute_geohash_for_undefined_srid_is_a_data_exception() {
        let srid = nodedb_types::geometry::Srid::new(999).unwrap();
        let geom = SridGeometry::new(srid, Geometry::point(1.0, 2.0));
        let err = compute_geohash(&geom, &crs()).unwrap_err();
        assert!(matches!(err, LiteError::DataException { .. }), "{err:?}");
    }

    #[test]
    fn non_spatial_profile_returns_none() {
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("geom", ColumnType::Geometry),
        ])
        .expect("valid");
        let values = vec![
            Value::Integer(1),
            Value::Geometry(SridGeometry::wgs84(Geometry::Point {
                coordinates: [0.0, 0.0],
            })),
        ];

        let result = extract_geometry(&schema, &ColumnarProfile::Plain, &values, &crs()).unwrap();
        assert!(result.is_none());
    }
}
