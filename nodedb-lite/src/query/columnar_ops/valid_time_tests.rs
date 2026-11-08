// SPDX-License-Identifier: Apache-2.0
//! Valid-time admission applies to physical scans too.

use super::*;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

#[tokio::test]
async fn physical_valid_time_requires_bitemporal_validity_columns() {
    for bitemporal in [false, true] {
        for validity_columns in [0, 1, 2] {
            let engine = crate::query::engine::test_engine().await;
            let mut columns = vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()];
            if validity_columns > 0 {
                columns.push(ColumnDef::nullable("_ts_valid_from", ColumnType::Int64));
            }
            if validity_columns > 1 {
                columns.push(ColumnDef::nullable("_ts_valid_until", ColumnType::Int64));
            }
            engine
                .columnar
                .create_collection(
                    "validity",
                    ColumnarSchema::new(columns).expect("schema"),
                    ColumnarProfile::Plain,
                    bitemporal,
                )
                .await
                .expect("create");
            let mut params = super::tests::params(VersionCut::Current);
            params.valid_at_ms = Some(100);
            let result = scan(&engine, "validity", params).await;
            if bitemporal && validity_columns == 2 {
                assert!(result.expect("admitted").rows.is_empty());
            } else {
                assert!(matches!(result, Err(LiteError::Unsupported { .. })));
            }
        }
    }
}

#[tokio::test]
async fn physical_valid_time_requires_integer_millisecond_column_types() {
    for unsupported in [
        ColumnType::String,
        ColumnType::Timestamp,
        ColumnType::Timestamptz,
        ColumnType::SystemTimestamp,
    ] {
        for unsupported_from in [false, true] {
            let engine = crate::query::engine::test_engine().await;
            let (from_type, until_type) = if unsupported_from {
                (unsupported, ColumnType::Int64)
            } else {
                (ColumnType::Int64, unsupported)
            };
            let schema = ColumnarSchema::new(vec![
                ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
                ColumnDef::nullable("_ts_valid_from", from_type),
                ColumnDef::nullable("_ts_valid_until", until_type),
            ])
            .expect("schema");
            engine
                .columnar
                .create_collection("validity", schema, ColumnarProfile::Plain, true)
                .await
                .expect("create");
            let mut params = super::tests::params(VersionCut::Current);
            params.valid_at_ms = Some(100);
            assert!(matches!(
                scan(&engine, "validity", params).await,
                Err(LiteError::Unsupported { .. })
            ));
        }
    }
}

#[test]
fn unsupported_runtime_validity_bounds_return_typed_refusals() {
    for bound in [
        Some(Value::String("100".into())),
        Some(Value::Bool(true)),
        None,
    ] {
        let result = validity_bound_ms("validity", "_ts_valid_from", bound.as_ref());
        assert!(matches!(result, Err(LiteError::Unsupported { .. })));
    }
    assert_eq!(
        validity_bound_ms("validity", "_ts_valid_from", Some(&Value::Null)).expect("unbounded"),
        None
    );
    assert_eq!(
        validity_bound_ms("validity", "_ts_valid_from", Some(&Value::Integer(100)))
            .expect("milliseconds"),
        Some(100)
    );
}

#[tokio::test]
async fn valid_time_points_use_half_open_intervals() {
    let engine = crate::query::engine::test_engine().await;
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("_ts_valid_from", ColumnType::Int64),
        ColumnDef::nullable("_ts_valid_until", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .columnar
        .create_collection("validity", schema, ColumnarProfile::Plain, true)
        .await
        .expect("create");
    engine
        .columnar
        .insert(
            "validity",
            &[Value::Integer(1), Value::Integer(100), Value::Integer(200)],
            1,
        )
        .await
        .expect("bounded interval");
    engine
        .columnar
        .insert(
            "validity",
            &[Value::Integer(2), Value::Integer(200), Value::Null],
            2,
        )
        .await
        .expect("open interval");
    for (point, ids) in [(99, vec![]), (100, vec![1]), (199, vec![1]), (200, vec![2])] {
        let mut params = super::tests::params(VersionCut::Current);
        params.valid_at_ms = Some(point);
        let result = scan(&engine, "validity", params).await.expect("point");
        assert_eq!(
            result
                .rows
                .iter()
                .map(|row| row[0].clone())
                .collect::<Vec<_>>(),
            ids.into_iter().map(Value::Integer).collect::<Vec<_>>()
        );
    }
}
