// SPDX-License-Identifier: Apache-2.0

//! The coordinate box and polygon zone an array read covers.
//!
//! A zone without an SRID lists positions in dim coordinates. A zone with
//! an SRID lists positions in that CRS. It is drawn over the array's georef
//! axes and framed into dim coordinates once, at plan time. Either way the
//! zone's extent narrows the coordinate box, so a read prunes by box first.

use nodedb_array::query::region::{ArrayRegion, PolygonZone, ZonePolygon};
use nodedb_array::query::slice::{DimRange, Slice};
use nodedb_array::query::zone_frame::build_zone_frame;
use nodedb_array::schema::{ArraySchema, DimType};
use nodedb_array::types::domain::DomainBound;
use nodedb_crs::CrsContext;
use nodedb_sql::types_array::{ArraySliceAst, ArrayZoneAst};

use crate::engine::array::errors::zone_frame_error;
use crate::error::LiteError;

use super::coerce::{coerce_coord, coord_to_domain_bound};

/// The engine slice of a named-dim slice predicate over array `name`. A dim
/// no range names stays unconstrained. `func` prefixes every error.
pub(super) fn resolve_slice(
    func: &str,
    name: &str,
    ast: &ArraySliceAst,
    schema: &ArraySchema,
) -> Result<Slice, LiteError> {
    let mut dim_ranges: Vec<Option<DimRange>> = vec![None; schema.dims.len()];
    for r in &ast.dim_ranges {
        let idx = schema
            .dims
            .iter()
            .position(|d| d.name == r.dim)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("{func}: array '{name}' has no dim '{}'", r.dim),
            })?;
        let dtype = schema.dims[idx].dtype;
        let lo = coerce_coord(&r.lo, dtype, &r.dim)?;
        let hi = coerce_coord(&r.hi, dtype, &r.dim)?;
        dim_ranges[idx] = Some(DimRange::new(
            coord_to_domain_bound(lo),
            coord_to_domain_bound(hi),
        ));
    }
    Ok(Slice::new(dim_ranges))
}

/// The region an aggregate reads: the box `slice` names, narrowed by
/// `zone`. `None` when neither constrains the read.
pub(super) fn resolve_region(
    name: &str,
    slice: &ArraySliceAst,
    zone: Option<&ArrayZoneAst>,
    schema: &ArraySchema,
    crs: &CrsContext<'_>,
) -> Result<Option<ArrayRegion>, LiteError> {
    if slice.dim_ranges.is_empty() && zone.is_none() {
        return Ok(None);
    }
    let mut engine_slice = resolve_slice("ARRAY_AGG", name, slice, schema)?;
    let zone = zone
        .map(|z| lower_zone("ARRAY_AGG", name, z, schema, &mut engine_slice, crs))
        .transpose()?;
    Ok(Some(ArrayRegion::new(engine_slice, zone)))
}

/// The engine zone `zone` names. Its extent narrows `slice`.
pub(super) fn lower_zone(
    func: &str,
    name: &str,
    zone: &ArrayZoneAst,
    schema: &ArraySchema,
    slice: &mut Slice,
    crs: &CrsContext<'_>,
) -> Result<PolygonZone, LiteError> {
    let x = zone_axis(func, name, &zone.x_dim, schema)?;
    let y = zone_axis(func, name, &zone.y_dim, schema)?;
    let polygons = lower_polygons(func, zone)?;
    let frame = match zone.srid {
        None => None,
        Some(code) => {
            let zone_srid = crs
                .resolve_u32(code)
                .map_err(|e| LiteError::DataException {
                    detail: format!("{func}: zone SRID: {e}"),
                })?;
            check_georef_axes(func, name, schema, x.dim, y.dim)?;
            Some(
                build_zone_frame(schema, zone_srid, &polygons, crs)
                    .map_err(|e| zone_frame_error(func, e))?,
            )
        }
    };
    let extent = match &frame {
        Some(frame) => Some(frame.dim_bbox),
        None => zone_bbox(&polygons),
    };
    if let Some([x0, y0, x1, y1]) = extent {
        for (axis, lo, hi) in [(x, x0, x1), (y, y0, y1)] {
            let (lo, hi) = if axis.float {
                (DomainBound::Float64(lo), DomainBound::Float64(hi))
            } else {
                (
                    DomainBound::Int64(int_bound(func, lo.ceil())?),
                    DomainBound::Int64(int_bound(func, hi.floor())?),
                )
            };
            if let Some(range) = slice.dim_ranges.get_mut(axis.dim as usize) {
                narrow(range, lo, hi);
            }
        }
    }
    Ok(PolygonZone {
        x_dim: x.dim,
        y_dim: y.dim,
        polygons,
        frame,
    })
}

/// One zone axis: its dim index and whether the dim holds floats.
#[derive(Clone, Copy)]
struct ZoneAxis {
    dim: u32,
    float: bool,
}

fn zone_axis(
    func: &str,
    name: &str,
    dim: &str,
    schema: &ArraySchema,
) -> Result<ZoneAxis, LiteError> {
    let idx = schema
        .dims
        .iter()
        .position(|d| d.name == dim)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("{func}: array '{name}' has no dim '{dim}'"),
        })?;
    let float = match schema.dims[idx].dtype {
        DimType::Int64 => false,
        DimType::Float64 => true,
        other @ (DimType::TimestampMs | DimType::String) => {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "{func}: zone dim '{dim}' is {other:?}; a zone needs an INT64 or FLOAT64 dim"
                ),
            });
        }
    };
    let dim = u32::try_from(idx).map_err(|_| LiteError::BadRequest {
        detail: format!("{func}: zone dim '{dim}' is past the dim index range"),
    })?;
    Ok(ZoneAxis { dim, float })
}

/// A zone with an SRID must be drawn over the georef axes, x then y.
fn check_georef_axes(
    func: &str,
    name: &str,
    schema: &ArraySchema,
    x_dim: u32,
    y_dim: u32,
) -> Result<(), LiteError> {
    let not_ready = |detail: String| LiteError::ObjectNotReady {
        object: format!("array '{name}'"),
        detail,
    };
    let georef = schema.georef.as_ref().ok_or_else(|| {
        not_ready(format!(
            "{func}: array '{name}' has no GEOREF; a zone with an SRID prefix needs one"
        ))
    })?;
    if (georef.x_dim, georef.y_dim) != (x_dim, y_dim) {
        return Err(not_ready(format!(
            "{func}: a zone with an SRID prefix is drawn over the GEOREF axes of array \
             '{name}', x then y"
        )));
    }
    Ok(())
}

fn lower_polygons(func: &str, zone: &ArrayZoneAst) -> Result<Vec<ZonePolygon>, LiteError> {
    zone.polygons
        .iter()
        .map(|rings| {
            let (exterior, holes) = rings.split_first().ok_or_else(|| LiteError::BadRequest {
                detail: format!("{func}: a zone polygon has no exterior ring"),
            })?;
            Ok(ZonePolygon {
                exterior: exterior.clone(),
                holes: holes.to_vec(),
            })
        })
        .collect()
}

fn int_bound(func: &str, v: f64) -> Result<i64, LiteError> {
    if !v.is_finite() {
        return Err(LiteError::DataException {
            detail: format!("{func}: zone extent {v} is not finite"),
        });
    }
    Ok(v as i64)
}

/// The `[x0, y0, x1, y1]` box around every exterior position.
fn zone_bbox(polygons: &[ZonePolygon]) -> Option<[f64; 4]> {
    let mut points = polygons.iter().flat_map(|p| p.exterior.iter());
    let first = points.next()?;
    let mut b = [first[0], first[1], first[0], first[1]];
    for p in points {
        b[0] = b[0].min(p[0]);
        b[1] = b[1].min(p[1]);
        b[2] = b[2].max(p[0]);
        b[3] = b[3].max(p[1]);
    }
    Some(b)
}

/// `range` intersected with `[lo, hi]`.
fn narrow(range: &mut Option<DimRange>, lo: DomainBound, hi: DomainBound) {
    *range = Some(match range.take() {
        None => DimRange::new(lo, hi),
        Some(r) => DimRange::new(
            if lo > r.lo { lo } else { r.lo },
            if hi < r.hi { hi } else { r.hi },
        ),
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, AttrType, DimSpec};
    use nodedb_array::types::domain::Domain;

    fn schema() -> ArraySchema {
        let dim = |name: &str| {
            DimSpec::new(
                name,
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            )
        };
        ArraySchemaBuilder::new("img")
            .dim(dim("row"))
            .dim(dim("col"))
            .attr(AttrSpec::new("b1", AttrType::Float64, true))
            .tile_extents(vec![4, 4])
            .build()
            .unwrap()
    }

    fn square(srid: Option<u32>) -> ArrayZoneAst {
        ArrayZoneAst {
            polygons: vec![vec![vec![
                [1.5, 2.5],
                [7.25, 2.5],
                [7.25, 6.5],
                [1.5, 6.5],
                [1.5, 2.5],
            ]]],
            x_dim: "col".into(),
            y_dim: "row".into(),
            srid,
        }
    }

    #[test]
    fn a_dim_zone_narrows_the_box_to_its_extent() {
        let region = resolve_region(
            "img",
            &ArraySliceAst::default(),
            Some(&square(None)),
            &schema(),
            &CrsContext::builtin_only(),
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            region.slice.dim_ranges[1],
            Some(DimRange::new(DomainBound::Int64(2), DomainBound::Int64(7)))
        );
        assert_eq!(
            region.slice.dim_ranges[0],
            Some(DimRange::new(DomainBound::Int64(3), DomainBound::Int64(6)))
        );
        let zone = region.zone.unwrap();
        assert_eq!((zone.x_dim, zone.y_dim), (1, 0));
        assert!(zone.frame.is_none());
    }

    #[test]
    fn an_srid_zone_on_an_array_with_no_georef_is_not_ready() {
        let err = resolve_region(
            "img",
            &ArraySliceAst::default(),
            Some(&square(Some(4326))),
            &schema(),
            &CrsContext::builtin_only(),
        );
        assert!(
            matches!(err, Err(LiteError::ObjectNotReady { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn no_box_and_no_zone_reads_the_whole_array() {
        let region = resolve_region(
            "img",
            &ArraySliceAst::default(),
            None,
            &schema(),
            &CrsContext::builtin_only(),
        )
        .unwrap();
        assert!(region.is_none());
    }
}
