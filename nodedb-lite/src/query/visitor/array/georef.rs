// SPDX-License-Identifier: Apache-2.0

//! Georef and attr metadata: SQL forms to engine forms, and the schema an
//! `ALTER ARRAY` of either produces.
//!
//! Neither is part of `content_msgpack`, so a change keeps `schema_hash` and
//! every segment valid. An unknown dim is a bad request. Every other georef
//! or metadata fault is SQLSTATE `22000`.

use nodedb_array::schema::{ArrayGeoref, ArraySchema, AttrMeta, DimSpec, GeoTransform};
use nodedb_crs::CrsContext;
use nodedb_sql::types_array::{
    ArrayAttrMetaAlter, ArrayAttrMetaAst, ArrayGeorefAlter, ArrayGeorefAst,
};

use crate::engine::array::errors::array_error;
use crate::error::LiteError;

/// The engine form of `ast`.
pub(super) fn meta_from_ast(ast: &ArrayAttrMetaAst) -> AttrMeta {
    AttrMeta {
        nodata: ast.nodata,
        scale: ast.scale,
        offset: ast.offset,
        units: ast.units.clone(),
    }
}

/// The SQL form of `meta`.
fn meta_ast(meta: &AttrMeta) -> ArrayAttrMetaAst {
    ArrayAttrMetaAst {
        nodata: meta.nodata,
        scale: meta.scale,
        offset: meta.offset,
        units: meta.units.clone(),
    }
}

/// The engine georef `ast` names, its axes resolved against `dims`.
pub(super) fn georef_from_ast(
    array: &str,
    ast: &ArrayGeorefAst,
    dims: &[DimSpec],
    crs: &CrsContext<'_>,
) -> Result<ArrayGeoref, LiteError> {
    let srid = crs
        .resolve_u32(ast.srid)
        .map_err(|e| LiteError::DataException {
            detail: format!("array '{array}' GEOREF: {e}"),
        })?;
    let index = |name: &str| {
        dims.iter()
            .position(|d| d.name == name)
            .and_then(|i| u32::try_from(i).ok())
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{array}' GEOREF: no dim '{name}'"),
            })
    };
    Ok(ArrayGeoref {
        srid,
        x_dim: index(&ast.x_dim)?,
        y_dim: index(&ast.y_dim)?,
        transform: ast.transform.map(GeoTransform),
    })
}

/// `schema` with the georef `change` applied.
pub(super) fn regeoref_schema(
    statement: &str,
    schema: ArraySchema,
    change: &ArrayGeorefAlter,
    crs: &CrsContext<'_>,
) -> Result<ArraySchema, LiteError> {
    let georef = match change {
        ArrayGeorefAlter::Set(ast) => Some(georef_from_ast(&schema.name, ast, &schema.dims, crs)?),
        ArrayGeorefAlter::Drop => None,
    };
    schema
        .with_georef(georef)
        .map_err(|e| array_error(statement, e))
}

/// `schema` with the attr metadata `change` applied. A field the change
/// does not name keeps its value.
pub(super) fn remeta_schema(
    statement: &str,
    schema: ArraySchema,
    change: &ArrayAttrMetaAlter,
) -> Result<ArraySchema, LiteError> {
    let current = schema
        .attr(&change.attr)
        .map(|a| meta_ast(&a.meta))
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("{statement}: no attr '{}'", change.attr),
        })?;
    let next = meta_from_ast(&change.change.apply(&current));
    schema
        .with_attr_meta(&change.attr, next)
        .map_err(|e| array_error(statement, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_array::schema::{ArraySchemaBuilder, AttrSpec, AttrType, DimType};
    use nodedb_array::types::domain::{Domain, DomainBound};
    use nodedb_sql::types_array::{ArrayAttrMetaChange, ArrayAttrMetaKey};

    fn schema() -> ArraySchema {
        let dim = |name: &str| {
            DimSpec::new(
                name,
                DimType::Int64,
                Domain::new(DomainBound::Int64(0), DomainBound::Int64(1023)),
            )
        };
        ArraySchemaBuilder::new("scene")
            .dim(dim("row"))
            .dim(dim("col"))
            .attr(AttrSpec::new("red", AttrType::UInt16, true))
            .tile_extents(vec![256, 256])
            .build()
            .unwrap()
    }

    fn georef() -> ArrayGeorefAst {
        ArrayGeorefAst {
            srid: 4326,
            x_dim: "col".into(),
            y_dim: "row".into(),
            transform: Some([100.5, 0.001, 0.0, 6.5, 0.0, -0.001]),
        }
    }

    #[test]
    fn georef_set_then_drop_keeps_content() {
        let crs = CrsContext::builtin_only();
        let set =
            regeoref_schema("ALTER", schema(), &ArrayGeorefAlter::Set(georef()), &crs).unwrap();
        let g = set.georef.as_ref().unwrap();
        assert_eq!((g.x_dim, g.y_dim), (1, 0));
        assert_eq!(
            set.content_msgpack().unwrap(),
            schema().content_msgpack().unwrap()
        );
        let dropped = regeoref_schema("ALTER", set, &ArrayGeorefAlter::Drop, &crs).unwrap();
        assert_eq!(dropped, schema());
    }

    #[test]
    fn an_unknown_srid_is_a_data_exception() {
        let crs = CrsContext::builtin_only();
        let mut bad = georef();
        bad.srid = 999_999;
        let err = regeoref_schema("ALTER", schema(), &ArrayGeorefAlter::Set(bad), &crs);
        assert!(
            matches!(err, Err(LiteError::DataException { .. })),
            "{err:?}"
        );
    }

    #[test]
    fn meta_set_merges_and_drop_clears() {
        let set = ArrayAttrMetaAlter {
            attr: "red".into(),
            change: ArrayAttrMetaChange::Set(ArrayAttrMetaAst {
                nodata: Some(0.0),
                scale: Some(0.5),
                ..ArrayAttrMetaAst::default()
            }),
        };
        let with = remeta_schema("ALTER", schema(), &set).unwrap();
        assert_eq!(with.attrs[0].meta.scale, Some(0.5));
        let drop_scale = ArrayAttrMetaAlter {
            attr: "red".into(),
            change: ArrayAttrMetaChange::Drop(vec![ArrayAttrMetaKey::Scale]),
        };
        let without = remeta_schema("ALTER", with, &drop_scale).unwrap();
        assert_eq!(without.attrs[0].meta.scale, None);
        assert_eq!(without.attrs[0].meta.nodata, Some(0.0));
    }

    #[test]
    fn an_unrepresentable_nodata_is_a_data_exception() {
        let set = ArrayAttrMetaAlter {
            attr: "red".into(),
            change: ArrayAttrMetaChange::Set(ArrayAttrMetaAst {
                nodata: Some(-1.0),
                ..ArrayAttrMetaAst::default()
            }),
        };
        let err = remeta_schema("ALTER", schema(), &set);
        assert!(
            matches!(err, Err(LiteError::DataException { .. })),
            "{err:?}"
        );
    }
}
