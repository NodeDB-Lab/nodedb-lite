// SPDX-License-Identifier: Apache-2.0

//! The SQL catalog view of an array schema.
//!
//! The array DML and `ALTER ARRAY ... ALTER ATTR` planners check a statement
//! against this view. Its dims, attrs and georef mirror the engine schema.

use nodedb_array::schema::{ArraySchema, AttrMeta, AttrType, DimType};
use nodedb_array::types::domain::DomainBound;
use nodedb_sql::catalog::ArrayCatalogView;
use nodedb_sql::types_array::{
    ArrayAttrAst, ArrayAttrMetaAst, ArrayAttrType, ArrayDimAst, ArrayDimType, ArrayDomainBound,
    ArrayGeorefAst,
};

/// The catalog view the planner reads for `schema`.
pub(super) fn array_catalog_view(schema: &ArraySchema) -> ArrayCatalogView {
    let dims = schema
        .dims
        .iter()
        .map(|d| ArrayDimAst {
            name: d.name.clone(),
            dtype: sql_dim_type(d.dtype),
            lo: sql_bound(&d.domain.lo),
            hi: sql_bound(&d.domain.hi),
        })
        .collect();
    let attrs = schema
        .attrs
        .iter()
        .map(|a| ArrayAttrAst {
            name: a.name.clone(),
            dtype: sql_attr_type(a.dtype),
            nullable: a.nullable,
            meta: attr_meta_ast(&a.meta),
        })
        .collect();
    ArrayCatalogView {
        name: schema.name.clone(),
        dims,
        attrs,
        tile_extents: schema.tile_extents.iter().map(|n| *n as i64).collect(),
        georef: georef_ast(schema),
    }
}

/// The SQL form of attr metadata `meta`.
pub(super) fn attr_meta_ast(meta: &AttrMeta) -> ArrayAttrMetaAst {
    ArrayAttrMetaAst {
        nodata: meta.nodata,
        scale: meta.scale,
        offset: meta.offset,
        units: meta.units.clone(),
    }
}

/// The SQL form of `schema`'s georef, its axes named by dim.
///
/// `None` when the schema has no georef. The schema builder refuses an axis
/// index that names no dim, so a stored schema never yields `None` for that.
fn georef_ast(schema: &ArraySchema) -> Option<ArrayGeorefAst> {
    let georef = schema.georef.as_ref()?;
    let dim_name = |index: u32| {
        usize::try_from(index)
            .ok()
            .and_then(|i| schema.dims.get(i))
            .map(|d| d.name.clone())
    };
    Some(ArrayGeorefAst {
        srid: georef.srid.code(),
        x_dim: dim_name(georef.x_dim)?,
        y_dim: dim_name(georef.y_dim)?,
        transform: georef.transform.map(|gt| gt.0),
    })
}

fn sql_dim_type(t: DimType) -> ArrayDimType {
    match t {
        DimType::Int64 => ArrayDimType::Int64,
        DimType::Float64 => ArrayDimType::Float64,
        DimType::TimestampMs => ArrayDimType::TimestampMs,
        DimType::String => ArrayDimType::String,
    }
}

fn sql_attr_type(t: AttrType) -> ArrayAttrType {
    match t {
        AttrType::Int64 => ArrayAttrType::Int64,
        AttrType::Float64 => ArrayAttrType::Float64,
        AttrType::String => ArrayAttrType::String,
        AttrType::Bytes => ArrayAttrType::Bytes,
        AttrType::UInt8 => ArrayAttrType::UInt8,
        AttrType::Int16 => ArrayAttrType::Int16,
        AttrType::UInt16 => ArrayAttrType::UInt16,
        AttrType::Int32 => ArrayAttrType::Int32,
        AttrType::UInt32 => ArrayAttrType::UInt32,
        AttrType::Float32 => ArrayAttrType::Float32,
        AttrType::Int8 => ArrayAttrType::Int8,
    }
}

fn sql_bound(b: &DomainBound) -> ArrayDomainBound {
    match b {
        DomainBound::Int64(v) => ArrayDomainBound::Int64(*v),
        DomainBound::Float64(v) => ArrayDomainBound::Float64(*v),
        DomainBound::TimestampMs(v) => ArrayDomainBound::TimestampMs(*v),
        DomainBound::String(v) => ArrayDomainBound::String(v.clone()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, DimSpec};
    use nodedb_array::types::domain::Domain;

    #[test]
    fn the_view_mirrors_the_schema() {
        let schema = ArraySchemaBuilder::new("grid")
            .dim(DimSpec::new(
                "x",
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
            ))
            .attr(
                AttrSpec::new("v", AttrType::Int64, true).with_meta(AttrMeta {
                    scale: Some(0.5),
                    ..AttrMeta::default()
                }),
            )
            .tile_extents(vec![4])
            .build()
            .expect("schema");
        let view = array_catalog_view(&schema);
        assert_eq!(view.name, "grid");
        assert_eq!(view.dims.len(), 1);
        assert_eq!(view.dims[0].dtype, ArrayDimType::Int64);
        assert_eq!(view.dims[0].hi, ArrayDomainBound::Int64(15));
        assert_eq!(view.attrs[0].dtype, ArrayAttrType::Int64);
        assert_eq!(view.attrs[0].meta.scale, Some(0.5));
        assert_eq!(view.tile_extents, vec![4]);
        assert!(view.georef.is_none());
    }
}
