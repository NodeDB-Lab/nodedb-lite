// SPDX-License-Identifier: Apache-2.0

//! DDL lowerings: `CreateArray`, `DropArray`, `AlterArray`.

use nodedb_array::types::ArrayId;
use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::ArrayOp;
use nodedb_sql::{AlterArrayVisitArgs, CreateArrayVisitArgs};
use nodedb_types::result::QueryResult;

use crate::engine::array::alter::ArrayAlter;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::meta_ops;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::query::visitor::adapter::LiteFut;
use crate::storage::engine::StorageEngine;

use super::georef::{regeoref_schema, remeta_schema};
use super::schema::{LITE_TENANT, SchemaParts, build_schema, load_schema};

/// Lower `SqlPlan::CreateArray` → `ArrayOp::OpenArray`.
pub(crate) fn lower_create_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: CreateArrayVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let CreateArrayVisitArgs {
        name,
        dims,
        attrs,
        tile_extents,
        cell_order,
        tile_order,
        georef,
        prefix_bits,
        audit_retain_ms,
        minimum_audit_retain_ms,
    } = args;
    let schema = build_schema(
        SchemaParts {
            name,
            dims,
            attrs,
            tile_extents,
            cell_order,
            tile_order,
            georef,
        },
        &engine.crs_context(),
    )?;
    let schema_bytes = zerompk::to_msgpack_vec(&schema).map_err(|e| LiteError::Serialization {
        detail: format!("encode array schema: {e}"),
    })?;
    let schema_hash = crate::engine::array::catalog::hash_schema(&schema)?;
    let aid = ArrayId::new(LITE_TENANT, name);
    // Retention is held as milliseconds since epoch arithmetic downstream
    // (`now_ms - audit_retain_ms`), so it is signed there. A value past
    // `i64::MAX` is refused rather than cast: wrapping it negative would put
    // the purge horizon in the future and delete every tile version the array
    // has, which is the opposite of what a retention setting asks for.
    let audit_retain_ms = match audit_retain_ms {
        Some(ms) => Some(i64::try_from(ms).map_err(|_| LiteError::BadRequest {
            detail: format!(
                "CREATE ARRAY {name}: audit_retain_ms {ms} exceeds the maximum \
                 supported retention of {} ms",
                i64::MAX
            ),
        })?),
        None => None,
    };
    let op = ArrayOp::OpenArray {
        array_id: aid,
        schema_msgpack: schema_bytes,
        schema_hash,
        prefix_bits,
        audit_retain_ms,
        minimum_audit_retain_ms,
    };
    let mut phys = LiteDataPlaneVisitor::new(engine);
    let fut = phys.array(&op)?;
    Ok(Box::pin(fut))
}

/// Lower `SqlPlan::DropArray` → `ArrayOp::DropArray`.
pub(crate) fn lower_drop_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    name: &str,
    if_exists: bool,
) -> Result<LiteFut<'a>, LiteError> {
    let name_owned = name.to_string();
    Ok(Box::pin(async move {
        let exists = engine
            .array_state
            .lock()
            .await
            .arrays
            .contains_key(&name_owned);
        if !exists {
            if if_exists {
                return Ok(QueryResult {
                    columns: vec![],
                    rows: vec![],
                    rows_affected: 0,
                    command: None,
                });
            }
            return Err(LiteError::BadRequest {
                detail: format!("DROP ARRAY: array '{name_owned}' not found"),
            });
        }
        let aid = ArrayId::new(LITE_TENANT, &name_owned);
        let op = ArrayOp::DropArray { array_id: aid };
        let mut phys = LiteDataPlaneVisitor::new(engine);
        phys.array(&op)?.await
    }))
}

/// Lower `SqlPlan::AlterArray` → `meta_ops::handle_alter_array`.
///
/// A georef or attr metadata change re-encodes the schema at plan time. One
/// statement makes one change, so at most one applies.
pub(crate) fn lower_alter_array<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: AlterArrayVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let AlterArrayVisitArgs {
        name,
        audit_retain_ms,
        minimum_audit_retain_ms,
        georef,
        attr_meta,
    } = args;
    let statement = format!("ALTER ARRAY {name}");
    let schema = match (georef, attr_meta) {
        (Some(change), _) => Some(regeoref_schema(
            &statement,
            load_schema(engine, name)?,
            change,
            &engine.crs_context(),
        )?),
        (None, Some(change)) => Some(remeta_schema(
            &statement,
            load_schema(engine, name)?,
            change,
        )?),
        (None, None) => None,
    };
    let alter = ArrayAlter {
        audit_retain_ms,
        minimum_audit_retain_ms: minimum_audit_retain_ms.map(Some),
        schema,
    };
    let name = name.to_string();
    Ok(Box::pin(async move {
        meta_ops::handle_alter_array(engine, &name, alter).await
    }))
}

#[cfg(test)]
mod tests {
    use nodedb_sql::types_array::{
        ArrayAttrAst, ArrayAttrMetaAlter, ArrayAttrMetaAst, ArrayAttrMetaChange, ArrayAttrType,
        ArrayDimAst, ArrayDimType, ArrayDomainBound, ArrayGeorefAlter, ArrayGeorefAst,
    };

    use super::super::testing::{attr1_ast, create_args, dim1_ast, make_engine};
    use super::*;

    fn raster_dims() -> Vec<ArrayDimAst> {
        ["row", "col"]
            .into_iter()
            .map(|name| ArrayDimAst {
                name: name.to_string(),
                dtype: ArrayDimType::Int64,
                lo: ArrayDomainBound::Int64(0),
                hi: ArrayDomainBound::Int64(15),
            })
            .collect()
    }

    fn red_attr(meta: ArrayAttrMetaAst) -> Vec<ArrayAttrAst> {
        vec![ArrayAttrAst {
            name: "red".to_string(),
            dtype: ArrayAttrType::UInt16,
            nullable: true,
            meta,
        }]
    }

    fn pixel_georef() -> ArrayGeorefAst {
        ArrayGeorefAst {
            srid: 4326,
            x_dim: "col".into(),
            y_dim: "row".into(),
            transform: Some([100.0, 1.0, 0.0, 8.0, 0.0, -1.0]),
        }
    }

    #[tokio::test]
    async fn test_create_array() {
        let engine = make_engine().await;
        let (dims, attrs) = (dim1_ast(), attr1_ast());
        let fut = lower_create_array(&engine, create_args("arr1", &dims, &attrs, &[4]))
            .expect("lower");
        let r = fut.await.expect("execute");
        assert_eq!(r.rows_affected, 1);
    }

    #[tokio::test]
    async fn georef_and_attr_meta_read_back_after_create() {
        let engine = make_engine().await;
        let dims = raster_dims();
        let meta = ArrayAttrMetaAst {
            nodata: Some(0.0),
            scale: Some(0.5),
            offset: Some(-1.0),
            units: Some("reflectance".into()),
        };
        let attrs = red_attr(meta);
        let georef = pixel_georef();
        let mut args = create_args("scene", &dims, &attrs, &[4, 4]);
        args.georef = Some(&georef);
        lower_create_array(&engine, args)
            .expect("lower")
            .await
            .expect("execute");

        let schema = load_schema(&engine, "scene").expect("schema");
        let g = schema.georef.as_ref().expect("georef stored");
        assert_eq!(g.srid.code(), 4326);
        assert_eq!((g.x_dim, g.y_dim), (1, 0));
        assert_eq!(g.transform.map(|t| t.0), georef.transform);
        let m = &schema.attrs[0].meta;
        assert_eq!(m.nodata, Some(0.0));
        assert_eq!(m.scale, Some(0.5));
        assert_eq!(m.offset, Some(-1.0));
        assert_eq!(m.units.as_deref(), Some("reflectance"));

        // The georef and the metadata survive a reopen of the catalog.
        let reopened = crate::engine::array::ArrayEngineState::open(&engine.storage)
            .await
            .expect("reopen");
        assert_eq!(reopened.arrays["scene"].schema, schema);
    }

    #[tokio::test]
    async fn a_georef_on_an_unknown_dim_is_refused() {
        let engine = make_engine().await;
        let dims = raster_dims();
        let attrs = red_attr(ArrayAttrMetaAst::default());
        let mut georef = pixel_georef();
        georef.x_dim = "lon".into();
        let mut args = create_args("bad", &dims, &attrs, &[4, 4]);
        args.georef = Some(&georef);
        assert!(lower_create_array(&engine, args).is_err());
    }

    #[tokio::test]
    async fn alter_sets_and_drops_georef_and_attr_meta() {
        let engine = make_engine().await;
        let dims = raster_dims();
        let attrs = red_attr(ArrayAttrMetaAst::default());
        lower_create_array(&engine, create_args("scene", &dims, &attrs, &[4, 4]))
            .expect("lower")
            .await
            .expect("execute");
        let hash = engine.array_state.lock().await.arrays["scene"].schema_hash;

        let set = ArrayGeorefAlter::Set(pixel_georef());
        let alter = |georef, attr_meta| AlterArrayVisitArgs {
            name: "scene",
            audit_retain_ms: None,
            minimum_audit_retain_ms: None,
            georef,
            attr_meta,
        };
        lower_alter_array(&engine, alter(Some(&set), None))
            .expect("lower")
            .await
            .expect("execute");
        assert!(load_schema(&engine, "scene").unwrap().georef.is_some());

        let meta = ArrayAttrMetaAlter {
            attr: "red".into(),
            change: ArrayAttrMetaChange::Set(ArrayAttrMetaAst {
                nodata: Some(65535.0),
                ..ArrayAttrMetaAst::default()
            }),
        };
        lower_alter_array(&engine, alter(None, Some(&meta)))
            .expect("lower")
            .await
            .expect("execute");
        let schema = load_schema(&engine, "scene").unwrap();
        assert_eq!(schema.attrs[0].meta.nodata, Some(65535.0));
        assert!(schema.georef.is_some(), "a meta change keeps the georef");

        lower_alter_array(&engine, alter(Some(&ArrayGeorefAlter::Drop), None))
            .expect("lower")
            .await
            .expect("execute");
        assert!(load_schema(&engine, "scene").unwrap().georef.is_none());
        assert_eq!(
            engine.array_state.lock().await.arrays["scene"].schema_hash,
            hash,
            "georef and attr metadata stay out of the schema hash"
        );
    }

    #[tokio::test]
    async fn test_drop_array() {
        let engine = make_engine().await;
        let (dims, attrs) = (dim1_ast(), attr1_ast());
        lower_create_array(&engine, create_args("arr_drop", &dims, &attrs, &[4]))
            .unwrap()
            .await
            .unwrap();

        let fut = lower_drop_array(&engine, "arr_drop", false).expect("lower");
        let r = fut.await.expect("execute");
        assert_eq!(r.rows_affected, 1);
    }

    #[tokio::test]
    async fn test_drop_array_if_exists_missing() {
        let engine = make_engine().await;
        let fut = lower_drop_array(&engine, "nonexistent", true).expect("lower");
        let r = fut.await.expect("execute");
        assert_eq!(r.rows_affected, 0);
    }

    #[tokio::test]
    async fn test_alter_array() {
        let engine = make_engine().await;
        let (dims, attrs) = (dim1_ast(), attr1_ast());
        lower_create_array(&engine, create_args("arr_alt", &dims, &attrs, &[4]))
            .unwrap()
            .await
            .unwrap();

        let fut = lower_alter_array(
            &engine,
            AlterArrayVisitArgs {
                name: "arr_alt",
                audit_retain_ms: Some(Some(86_400_000)),
                minimum_audit_retain_ms: None,
                georef: None,
                attr_meta: None,
            },
        )
        .expect("lower");
        let r = fut.await.expect("execute");
        assert_eq!(r.rows_affected, 1);
        assert_eq!(
            engine.array_state.lock().await.arrays["arr_alt"].audit_retain_ms,
            Some(86_400_000),
            "the new retention reaches the live array"
        );
    }
}
