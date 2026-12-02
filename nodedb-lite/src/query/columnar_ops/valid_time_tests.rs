// SPDX-License-Identifier: Apache-2.0
//! Valid-time admission applies to physical scans too.

use super::*;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

/// A bitemporal collection always holds both valid columns, so it admits a
/// valid-time read whatever it declares. A plain collection refuses one.
#[tokio::test]
async fn physical_valid_time_requires_a_bitemporal_collection() {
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
            if bitemporal {
                assert!(result.expect("admitted").rows.is_empty());
            } else {
                assert!(matches!(result, Err(LiteError::Unsupported { .. })));
            }
        }
    }
}

/// A declared valid column of another type is replaced by the reserved
/// `Int64` column, so the read is admitted.
#[tokio::test]
async fn declared_valid_columns_of_another_type_are_replaced() {
    for declared in [
        ColumnType::String,
        ColumnType::Timestamp,
        ColumnType::Timestamptz,
        ColumnType::SystemTimestamp,
    ] {
        let engine = crate::query::engine::test_engine().await;
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("_ts_valid_from", declared),
            ColumnDef::nullable("_ts_valid_until", declared),
        ])
        .expect("schema");
        engine
            .columnar
            .create_collection("validity", schema, ColumnarProfile::Plain, true)
            .await
            .expect("create");
        let stored = engine.columnar.schema("validity").unwrap().unwrap();
        for column in &stored.columns[..3] {
            assert_eq!(column.column_type, ColumnType::Int64, "{declared}");
        }
        let mut params = super::tests::params(VersionCut::Current);
        params.valid_at_ms = Some(100);
        assert!(
            scan(&engine, "validity", params).await.is_ok(),
            "{declared}"
        );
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
            &[
                Value::Null,
                Value::Integer(100),
                Value::Integer(200),
                Value::Integer(1),
            ],
            1,
        )
        .await
        .expect("bounded interval");
    engine
        .columnar
        .insert(
            "validity",
            &[
                Value::Null,
                Value::Integer(200),
                Value::Null,
                Value::Integer(2),
            ],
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
                .map(|row| row[3].clone())
                .collect::<Vec<_>>(),
            ids.into_iter().map(Value::Integer).collect::<Vec<_>>()
        );
    }
}
