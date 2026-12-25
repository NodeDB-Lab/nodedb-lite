// SPDX-License-Identifier: Apache-2.0

//! Query lowerings: `ArraySlice`, `ArrayAgg`, `ArrayElementwise`.

use nodedb_array::types::ArrayId;
use nodedb_physical::PhysicalTaskVisitor;
use nodedb_physical::physical_plan::ArrayOp;
use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::types_array::ArrayBinaryOpAst;
use nodedb_sql::{ArrayAggVisitArgs, ArraySliceVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::LiteDataPlaneVisitor;
use crate::query::visitor::adapter::LiteFut;
use crate::storage::engine::StorageEngine;

use super::coerce::{map_binary_op, map_reducer};
use super::region::{lower_zone, resolve_region, resolve_slice};
use super::schema::{LITE_TENANT, extract_temporal, load_schema};

fn encode<T: zerompk::ToMessagePack>(what: &str, value: &T) -> Result<Vec<u8>, LiteError> {
    zerompk::to_msgpack_vec(value).map_err(|e| LiteError::Serialization {
        detail: format!("encode {what}: {e}"),
    })
}

/// Lower `SqlPlan::ArraySlice` → `ArrayOp::Slice`.
pub(crate) fn lower_array_slice<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: ArraySliceVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let ArraySliceVisitArgs {
        name,
        slice: slice_ast,
        attr_projection,
        limit,
        zone,
        temporal,
        physical,
    } = args;
    let schema = load_schema(engine, name)?;
    let mut slice = resolve_slice("ARRAY_SLICE", name, slice_ast, &schema)?;
    let zone_msgpack = match zone {
        None => Vec::new(),
        Some(zone) => {
            let crs = engine.crs_context();
            let lowered = lower_zone("ARRAY_SLICE", name, zone, &schema, &mut slice, &crs)?;
            encode("array slice zone", &lowered)?
        }
    };

    let attr_indices = attr_projection
        .iter()
        .map(|a| {
            schema
                .attrs
                .iter()
                .position(|spec| spec.name == *a)
                .map(|i| i as u32)
                .ok_or_else(|| LiteError::BadRequest {
                    detail: format!("ARRAY_SLICE: array '{name}' has no attr '{a}'"),
                })
        })
        .collect::<Result<Vec<_>, _>>()?;

    let (system_time, valid_at_ms) = extract_temporal("ARRAY_SLICE", temporal)?;
    let op = ArrayOp::Slice {
        array_id: ArrayId::new(LITE_TENANT, name),
        slice_msgpack: encode("slice predicate", &slice)?,
        attr_projection: attr_indices,
        limit,
        cell_filter: None,
        shard_bucket: None,
        system_time,
        valid_at_ms,
        zone_msgpack,
        physical,
    };
    let mut phys = LiteDataPlaneVisitor::new(engine);
    let fut = phys.array(&op)?;
    Ok(Box::pin(fut))
}

/// Lower `SqlPlan::ArrayAgg` → `ArrayOp::Aggregate`.
pub(crate) fn lower_array_agg<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: ArrayAggVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let ArrayAggVisitArgs {
        name,
        attr,
        reducer,
        group_by_dim,
        slice,
        zone,
        temporal,
        physical,
    } = args;
    let schema = load_schema(engine, name)?;
    let attr_idx = schema
        .attrs
        .iter()
        .position(|a| a.name == attr)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("ARRAY_AGG: array '{name}' has no attr '{attr}'"),
        })? as u32;

    let group_by_dim_idx: i32 = match group_by_dim {
        None => -1,
        Some(dim) => schema
            .dims
            .iter()
            .position(|d| d.name == dim)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("ARRAY_AGG: array '{name}' has no dim '{dim}'"),
            })? as i32,
    };

    let (system_time, valid_at_ms) = extract_temporal("ARRAY_AGG", temporal)?;
    let region = resolve_region(name, slice, zone, &schema, &engine.crs_context())?;
    let region_msgpack = match &region {
        Some(region) => encode("array region", region)?,
        None => Vec::new(),
    };
    let op = ArrayOp::Aggregate {
        array_id: ArrayId::new(LITE_TENANT, name),
        attr_idx,
        reducer: map_reducer(reducer)?,
        group_by_dim: group_by_dim_idx,
        cell_filter: None,
        return_partial: false,
        shard_bucket: None,
        system_time,
        valid_at_ms,
        region_msgpack,
        physical,
    };
    let mut phys = LiteDataPlaneVisitor::new(engine);
    let fut = phys.array(&op)?;
    Ok(Box::pin(fut))
}

/// One `SqlPlan::ArrayElementwise`.
pub(crate) struct ElementwiseCall<'a> {
    pub left: &'a str,
    pub right: &'a str,
    pub op: ArrayBinaryOpAst,
    pub attr: &'a str,
    pub temporal: &'a TemporalScope,
}

/// Lower `SqlPlan::ArrayElementwise` → `ArrayOp::Elementwise`.
pub(crate) fn lower_array_elementwise<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    call: ElementwiseCall<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let ElementwiseCall {
        left,
        right,
        op: op_ast,
        attr,
        temporal,
    } = call;
    let lschema = load_schema(engine, left)?;
    let rschema = load_schema(engine, right)?;

    if lschema.dims.len() != rschema.dims.len() || lschema.attrs.len() != rschema.attrs.len() {
        return Err(LiteError::BadRequest {
            detail: format!(
                "ARRAY_ELEMENTWISE: arrays '{left}' and '{right}' have different shapes"
            ),
        });
    }
    let attr_idx = lschema
        .attrs
        .iter()
        .position(|a| a.name == attr)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("ARRAY_ELEMENTWISE: array '{left}' has no attr '{attr}'"),
        })? as u32;
    if !rschema.attrs.iter().any(|a| a.name == attr) {
        return Err(LiteError::BadRequest {
            detail: format!("ARRAY_ELEMENTWISE: array '{right}' has no attr '{attr}'"),
        });
    }
    let (system_time, valid_at_ms) = extract_temporal("ARRAY_ELEMENTWISE", temporal)?;
    let op = ArrayOp::Elementwise {
        left: ArrayId::new(LITE_TENANT, left),
        right: ArrayId::new(LITE_TENANT, right),
        op: map_binary_op(op_ast),
        attr_idx,
        cell_filter: None,
        shard_bucket: None,
        system_time,
        valid_at_ms,
    };
    let mut phys = LiteDataPlaneVisitor::new(engine);
    let fut = phys.array(&op)?;
    Ok(Box::pin(fut))
}

#[cfg(test)]
mod tests {
    use nodedb_sql::temporal::TemporalScope;
    use nodedb_sql::types_array::{
        ArrayAttrAst, ArrayAttrLiteral, ArrayAttrMetaAst, ArrayAttrType, ArrayBinaryOpAst,
        ArrayCoordLiteral, ArrayInsertRow, ArrayReducerAst, ArraySliceAst, ArrayZoneAst,
        NamedDimRange,
    };
    use nodedb_types::value::Value;

    use super::super::ddl::lower_create_array;
    use super::super::dml::lower_insert_array;
    use super::super::maintenance::lower_array_flush;
    use super::super::testing::{attr1_ast, create_args, dim1_ast, make_engine};
    use super::*;
    use crate::PagedbStorageMem;

    async fn create(
        engine: &LiteQueryEngine<PagedbStorageMem>,
        name: &str,
        attrs: &[ArrayAttrAst],
    ) {
        let dims = dim1_ast();
        lower_create_array(engine, create_args(name, &dims, attrs, &[4]))
            .expect("lower create")
            .await
            .expect("create");
    }

    async fn put(
        engine: &LiteQueryEngine<PagedbStorageMem>,
        name: &str,
        x: i64,
        v: ArrayAttrLiteral,
    ) {
        let rows = vec![ArrayInsertRow {
            coords: vec![ArrayCoordLiteral::Int64(x)],
            attrs: vec![v],
        }];
        lower_insert_array(engine, name, &rows, None)
            .expect("lower insert")
            .await
            .expect("insert");
    }

    fn slice_args<'a>(
        name: &'a str,
        slice: &'a ArraySliceAst,
        attr_projection: &'a [String],
        zone: Option<&'a ArrayZoneAst>,
        temporal: &'a TemporalScope,
    ) -> ArraySliceVisitArgs<'a> {
        ArraySliceVisitArgs {
            name,
            slice,
            attr_projection,
            limit: Some(0),
            zone,
            temporal,
            physical: false,
        }
    }

    fn agg_args<'a>(
        name: &'a str,
        reducer: ArrayReducerAst,
        slice: &'a ArraySliceAst,
        temporal: &'a TemporalScope,
    ) -> ArrayAggVisitArgs<'a> {
        ArrayAggVisitArgs {
            name,
            attr: "v",
            reducer,
            group_by_dim: None,
            slice,
            zone: None,
            temporal,
            physical: false,
        }
    }

    async fn agg(
        engine: &LiteQueryEngine<PagedbStorageMem>,
        args: ArrayAggVisitArgs<'_>,
    ) -> nodedb_types::result::QueryResult {
        lower_array_agg(engine, args)
            .expect("lower agg")
            .await
            .expect("agg")
    }

    #[tokio::test]
    async fn slice_rows_name_dims_then_attrs() {
        let engine = make_engine().await;
        create(&engine, "arr_ins", &attr1_ast()).await;
        put(&engine, "arr_ins", 3, ArrayAttrLiteral::Int64(99)).await;
        lower_array_flush(&engine, "arr_ins")
            .unwrap()
            .await
            .unwrap();

        let slice_ast = ArraySliceAst {
            dim_ranges: vec![NamedDimRange {
                dim: "x".to_string(),
                lo: ArrayCoordLiteral::Int64(0),
                hi: ArrayCoordLiteral::Int64(15),
            }],
        };
        let temporal = TemporalScope::default();
        let r = lower_array_slice(
            &engine,
            slice_args("arr_ins", &slice_ast, &[], None, &temporal),
        )
        .expect("lower")
        .await
        .expect("execute");
        assert_eq!(r.columns, vec!["x".to_string(), "v".to_string()]);
        assert_eq!(r.rows, vec![vec![Value::Integer(3), Value::Integer(99)]]);
    }

    #[tokio::test]
    async fn slice_projects_attrs_and_honours_the_limit() {
        let engine = make_engine().await;
        let attrs = vec![
            attr1_ast().remove(0),
            ArrayAttrAst {
                name: "w".into(),
                dtype: ArrayAttrType::Float32,
                nullable: true,
                meta: ArrayAttrMetaAst::default(),
            },
        ];
        create(&engine, "proj", &attrs).await;
        for x in 0..3 {
            let rows = vec![ArrayInsertRow {
                coords: vec![ArrayCoordLiteral::Int64(x)],
                attrs: vec![ArrayAttrLiteral::Int64(x), ArrayAttrLiteral::Float64(0.5)],
            }];
            lower_insert_array(&engine, "proj", &rows, None)
                .unwrap()
                .await
                .unwrap();
        }
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let projection = ["w".to_string()];
        let mut args = slice_args("proj", &whole, &projection, None, &temporal);
        args.limit = Some(2);
        let r = lower_array_slice(&engine, args).unwrap().await.unwrap();
        assert_eq!(r.columns, vec!["x".to_string(), "w".to_string()]);
        assert_eq!(r.rows.len(), 2);
        assert_eq!(r.rows[0], vec![Value::Integer(0), Value::Float(0.5)]);
    }

    #[tokio::test]
    async fn slice_with_a_zone_keeps_only_the_cells_inside_it() {
        let engine = make_engine().await;
        let dims: Vec<_> = ["row", "col"]
            .into_iter()
            .map(|name| nodedb_sql::types_array::ArrayDimAst {
                name: name.into(),
                dtype: nodedb_sql::types_array::ArrayDimType::Int64,
                lo: nodedb_sql::types_array::ArrayDomainBound::Int64(0),
                hi: nodedb_sql::types_array::ArrayDomainBound::Int64(15),
            })
            .collect();
        let attrs = attr1_ast();
        lower_create_array(&engine, create_args("img", &dims, &attrs, &[4, 4]))
            .unwrap()
            .await
            .unwrap();
        for (row, col) in [(1, 1), (4, 4), (9, 9)] {
            let rows = vec![ArrayInsertRow {
                coords: vec![ArrayCoordLiteral::Int64(row), ArrayCoordLiteral::Int64(col)],
                attrs: vec![ArrayAttrLiteral::Int64(row * 10 + col)],
            }];
            lower_insert_array(&engine, "img", &rows, None)
                .unwrap()
                .await
                .unwrap();
        }
        let zone = ArrayZoneAst {
            polygons: vec![vec![vec![
                [2.5, 2.5],
                [6.5, 2.5],
                [6.5, 6.5],
                [2.5, 6.5],
                [2.5, 2.5],
            ]]],
            x_dim: "col".into(),
            y_dim: "row".into(),
            srid: None,
        };
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let r = lower_array_slice(
            &engine,
            slice_args("img", &whole, &[], Some(&zone), &temporal),
        )
        .unwrap()
        .await
        .unwrap();
        assert_eq!(
            r.rows,
            vec![vec![
                Value::Integer(4),
                Value::Integer(4),
                Value::Integer(44)
            ]]
        );
    }

    #[tokio::test]
    async fn sum_counts_an_overwritten_cell_once() {
        let engine = make_engine().await;
        create(&engine, "arr_agg", &attr1_ast()).await;
        for i in [1i64, 2, 3] {
            put(&engine, "arr_agg", i, ArrayAttrLiteral::Int64(i * 10)).await;
        }
        lower_array_flush(&engine, "arr_agg")
            .unwrap()
            .await
            .unwrap();
        // The overwrite takes a later system time than the first write.
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        put(&engine, "arr_agg", 3, ArrayAttrLiteral::Int64(100)).await;

        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let r = agg(
            &engine,
            agg_args("arr_agg", ArrayReducerAst::Sum, &whole, &temporal),
        )
        .await;
        assert_eq!(r.columns, vec!["result".to_string()]);
        assert_eq!(r.rows, vec![vec![Value::Integer(130)]]);
    }

    #[tokio::test]
    async fn median_interpolates_between_the_closest_ranks() {
        let engine = make_engine().await;
        create(&engine, "med", &attr1_ast()).await;
        for (x, v) in [(1, 10), (2, 40), (3, 20), (4, 30)] {
            put(&engine, "med", x, ArrayAttrLiteral::Int64(v)).await;
        }
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let r = agg(
            &engine,
            agg_args("med", ArrayReducerAst::Median, &whole, &temporal),
        )
        .await;
        assert_eq!(r.rows, vec![vec![Value::Float(25.0)]]);

        let box_ast = ArraySliceAst {
            dim_ranges: vec![NamedDimRange {
                dim: "x".into(),
                lo: ArrayCoordLiteral::Int64(1),
                hi: ArrayCoordLiteral::Int64(3),
            }],
        };
        let r = agg(
            &engine,
            agg_args("med", ArrayReducerAst::Median, &box_ast, &temporal),
        )
        .await;
        assert_eq!(
            r.rows,
            vec![vec![Value::Float(20.0)]],
            "the box limits the cells"
        );
    }

    #[tokio::test]
    async fn histogram_answers_every_bin() {
        let engine = make_engine().await;
        create(&engine, "hist", &attr1_ast()).await;
        for (x, v) in [(1, 5), (2, 15), (3, 16), (4, 35)] {
            put(&engine, "hist", x, ArrayAttrLiteral::Int64(v)).await;
        }
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let reducer = ArrayReducerAst::Histogram {
            bins: 4,
            lo: 0.0,
            hi: 40.0,
        };
        let r = agg(&engine, agg_args("hist", reducer, &whole, &temporal)).await;
        assert_eq!(
            r.columns,
            vec![
                "bin_lo".to_string(),
                "bin_hi".to_string(),
                "count".to_string()
            ]
        );
        let counts: Vec<Value> = r.rows.iter().map(|row| row[2].clone()).collect();
        assert_eq!(
            counts,
            vec![
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(0),
                Value::Integer(1)
            ]
        );
        assert_eq!(r.rows[1][0], Value::Float(10.0));
        assert_eq!(r.rows[1][1], Value::Float(20.0));
    }

    #[tokio::test]
    async fn a_malformed_histogram_is_refused_at_plan_time() {
        let engine = make_engine().await;
        create(&engine, "hbad", &attr1_ast()).await;
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let reducer = ArrayReducerAst::Histogram {
            bins: 0,
            lo: 0.0,
            hi: 1.0,
        };
        assert!(lower_array_agg(&engine, agg_args("hbad", reducer, &whole, &temporal)).is_err());
    }

    #[tokio::test]
    async fn physical_aggregate_skips_nodata_and_scales() {
        let engine = make_engine().await;
        let attrs = vec![ArrayAttrAst {
            name: "v".into(),
            dtype: ArrayAttrType::UInt16,
            nullable: true,
            meta: ArrayAttrMetaAst {
                nodata: Some(0.0),
                scale: Some(0.5),
                offset: Some(1.0),
                units: None,
            },
        }];
        create(&engine, "phys", &attrs).await;
        for (x, v) in [(1, 0), (2, 4), (3, 8)] {
            put(&engine, "phys", x, ArrayAttrLiteral::Int64(v)).await;
        }
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let raw = agg(
            &engine,
            agg_args("phys", ArrayReducerAst::Count, &whole, &temporal),
        )
        .await;
        assert_eq!(
            raw.rows,
            vec![vec![Value::Integer(2)]],
            "nodata is not data"
        );
        let mut args = agg_args("phys", ArrayReducerAst::Sum, &whole, &temporal);
        args.physical = true;
        let r = agg(&engine, args).await;
        assert_eq!(r.rows, vec![vec![Value::Float(3.0 + 5.0)]]);
    }

    #[tokio::test]
    async fn group_by_answers_one_row_per_key() {
        let engine = make_engine().await;
        create(&engine, "grp", &attr1_ast()).await;
        for x in [1i64, 2] {
            put(&engine, "grp", x, ArrayAttrLiteral::Int64(x)).await;
        }
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope::default();
        let mut args = agg_args("grp", ArrayReducerAst::Max, &whole, &temporal);
        args.group_by_dim = Some("x");
        let r = agg(&engine, args).await;
        assert_eq!(r.columns, vec!["group".to_string(), "result".to_string()]);
        assert_eq!(
            r.rows,
            vec![
                vec![Value::Integer(1), Value::Integer(1)],
                vec![Value::Integer(2), Value::Integer(2)]
            ]
        );
    }

    #[tokio::test]
    async fn a_value_past_a_narrow_width_is_out_of_range() {
        let engine = make_engine().await;
        let attrs = vec![ArrayAttrAst {
            name: "v".into(),
            dtype: ArrayAttrType::UInt8,
            nullable: false,
            meta: ArrayAttrMetaAst::default(),
        }];
        create(&engine, "narrow", &attrs).await;
        let rows = vec![ArrayInsertRow {
            coords: vec![ArrayCoordLiteral::Int64(0)],
            attrs: vec![ArrayAttrLiteral::Int64(256)],
        }];
        assert!(matches!(
            lower_insert_array(&engine, "narrow", &rows, None),
            Err(LiteError::NumericValueOutOfRange { .. })
        ));
    }

    #[tokio::test]
    async fn elementwise_reads_the_named_attr_of_each_pair() {
        let engine = make_engine().await;
        for (arr, v) in [("el_a", 5), ("el_b", 7)] {
            create(&engine, arr, &attr1_ast()).await;
            put(&engine, arr, 0, ArrayAttrLiteral::Int64(v)).await;
            lower_array_flush(&engine, arr).unwrap().await.unwrap();
        }
        let temporal = TemporalScope::default();
        let r = lower_array_elementwise(
            &engine,
            ElementwiseCall {
                left: "el_a",
                right: "el_b",
                op: ArrayBinaryOpAst::Add,
                attr: "v",
                temporal: &temporal,
            },
        )
        .expect("lower")
        .await
        .expect("execute");
        assert_eq!(r.columns, vec!["x".to_string(), "v".to_string()]);
        assert_eq!(r.rows, vec![vec![Value::Integer(0), Value::Integer(12)]]);
    }

    #[tokio::test]
    async fn all_versions_is_refused_typed() {
        let engine = make_engine().await;
        create(&engine, "av", &attr1_ast()).await;
        let whole = ArraySliceAst::default();
        let temporal = TemporalScope {
            system_time: nodedb_types::SystemTimeScope::AllVersions,
            ..TemporalScope::default()
        };
        let err = match lower_array_slice(&engine, slice_args("av", &whole, &[], None, &temporal)) {
            Err(e) => e,
            Ok(fut) => fut.await.expect_err("all versions"),
        };
        assert!(matches!(err, LiteError::Unsupported { .. }), "{err:?}");
    }

    /// A cell inserted with an interval is read `AS OF VALID TIME` only
    /// inside it. A cell inserted with none is valid for all time.
    #[tokio::test]
    async fn an_inserted_interval_bounds_valid_time_reads() {
        let engine = make_engine().await;
        create(&engine, "vt", &attr1_ast()).await;
        let row = |x: i64| {
            vec![ArrayInsertRow {
                coords: vec![ArrayCoordLiteral::Int64(x)],
                attrs: vec![ArrayAttrLiteral::Int64(x)],
            }]
        };
        let bounded = Some(nodedb_sql::types::ValidInterval {
            from_ms: 1_000,
            until_ms: Some(2_000),
        });
        lower_insert_array(&engine, "vt", &row(1), bounded)
            .expect("lower insert")
            .await
            .expect("insert bounded");
        lower_insert_array(&engine, "vt", &row(2), None)
            .expect("lower insert")
            .await
            .expect("insert unbounded");
        lower_array_flush(&engine, "vt")
            .expect("lower flush")
            .await
            .expect("flush");

        let whole = ArraySliceAst::default();
        for (at, expected) in [
            (0, vec![2]),
            (999, vec![2]),
            (1_000, vec![1, 2]),
            (1_999, vec![1, 2]),
            (2_000, vec![2]),
            (i64::MIN, vec![2]),
        ] {
            let temporal = TemporalScope {
                valid_time: nodedb_sql::temporal::ValidTime::At(at),
                ..TemporalScope::default()
            };
            let r = lower_array_slice(&engine, slice_args("vt", &whole, &[], None, &temporal))
                .expect("lower slice")
                .await
                .expect("slice");
            let mut xs: Vec<i64> = r
                .rows
                .iter()
                .filter_map(|row| match row.first() {
                    Some(Value::Integer(x)) => Some(*x),
                    _ => None,
                })
                .collect();
            xs.sort_unstable();
            assert_eq!(xs, expected, "valid at {at}");
        }
    }
}
