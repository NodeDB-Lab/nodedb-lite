// SPDX-License-Identifier: Apache-2.0

use std::sync::Arc;

use nodedb_array::schema::ArraySchemaBuilder;
use nodedb_array::schema::attr_spec::{AttrSpec, AttrType};
use nodedb_array::schema::dim_spec::{DimSpec, DimType};
use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::domain::{Domain, DomainBound};
use nodedb_types::OPEN_UPPER;

use super::*;
use crate::storage::pagedb_storage::PagedbStorageMem;

fn schema() -> ArraySchema {
    ArraySchemaBuilder::new("test")
        .dim(DimSpec::new(
            "x",
            DimType::Int64,
            Domain::new(DomainBound::Int64(0), DomainBound::Int64(15)),
        ))
        .attr(AttrSpec::new("v", AttrType::Int64, true))
        .tile_extents(vec![4])
        .build()
        .unwrap()
}

async fn storage() -> Arc<PagedbStorageMem> {
    Arc::new(PagedbStorageMem::open_in_memory().await.unwrap())
}

#[tokio::test]
async fn create_array_keeps_its_retention_policy() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "retained", schema(), Some(86_400_000), Some(3_600_000))
        .await
        .unwrap();

    assert_eq!(
        engine
            .arrays
            .get("retained")
            .and_then(|a| a.audit_retain_ms),
        Some(86_400_000),
        "the retention policy must reach the live array state"
    );

    let reopened = ArrayEngineState::open(&s).await.unwrap();
    assert_eq!(
        reopened
            .arrays
            .get("retained")
            .and_then(|a| a.audit_retain_ms),
        Some(86_400_000),
        "the retention policy must survive a reopen — it is persisted in \
         the catalog entry, not just held in memory"
    );
}

#[tokio::test]
async fn create_and_put_and_read() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "a", schema(), None, None)
        .await
        .unwrap();
    engine
        .put_cell(
            &s,
            "a",
            CellWrite {
                coord: vec![CoordValue::Int64(1)],
                attrs: vec![CellValue::Int64(42)],
                system_from_ms: 100,
                valid_from_ms: 0,
                valid_until_ms: OPEN_UPPER,
            },
        )
        .await
        .unwrap();
    engine.flush(&s, "a").await.unwrap();
    let result = engine
        .read_coord(&s, "a", &[CoordValue::Int64(1)], 200)
        .await
        .unwrap();
    assert!(result.is_some());
    assert_eq!(result.unwrap().attrs[0], CellValue::Int64(42));
}

#[tokio::test]
async fn delete_returns_none() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "b", schema(), None, None)
        .await
        .unwrap();
    engine
        .put_cell(
            &s,
            "b",
            CellWrite {
                coord: vec![CoordValue::Int64(2)],
                attrs: vec![CellValue::Int64(7)],
                system_from_ms: 10,
                valid_from_ms: 0,
                valid_until_ms: OPEN_UPPER,
            },
        )
        .await
        .unwrap();
    engine
        .delete_cell("b", vec![CoordValue::Int64(2)], 20)
        .unwrap();
    engine.flush(&s, "b").await.unwrap();
    let result = engine
        .read_coord(&s, "b", &[CoordValue::Int64(2)], 100)
        .await
        .unwrap();
    assert!(result.is_none());
}

#[tokio::test]
async fn open_restores_catalog() {
    let s = storage().await;
    {
        let mut engine = ArrayEngineState::open(&s).await.unwrap();
        engine
            .create_array(&s, "persist", schema(), None, None)
            .await
            .unwrap();
    }
    let engine2 = ArrayEngineState::open(&s).await.unwrap();
    assert!(engine2.arrays.contains_key("persist"));
}

#[tokio::test]
async fn bitemporal_as_of() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "bt", schema(), None, None)
        .await
        .unwrap();
    engine
        .put_cell(
            &s,
            "bt",
            CellWrite {
                coord: vec![CoordValue::Int64(0)],
                attrs: vec![CellValue::Int64(10)],
                system_from_ms: 100,
                valid_from_ms: 0,
                valid_until_ms: OPEN_UPPER,
            },
        )
        .await
        .unwrap();
    engine
        .put_cell(
            &s,
            "bt",
            CellWrite {
                coord: vec![CoordValue::Int64(0)],
                attrs: vec![CellValue::Int64(20)],
                system_from_ms: 200,
                valid_from_ms: 0,
                valid_until_ms: OPEN_UPPER,
            },
        )
        .await
        .unwrap();
    engine.flush(&s, "bt").await.unwrap();
    let r = engine
        .read_coord(&s, "bt", &[CoordValue::Int64(0)], 150)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r.attrs[0], CellValue::Int64(10));
    let r2 = engine
        .read_coord(&s, "bt", &[CoordValue::Int64(0)], 300)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(r2.attrs[0], CellValue::Int64(20));
}

async fn put_x(
    engine: &mut ArrayEngineState,
    s: &Arc<PagedbStorageMem>,
    name: &str,
    x: i64,
    sys: i64,
) {
    engine
        .put_cell(
            s,
            name,
            CellWrite {
                coord: vec![CoordValue::Int64(x)],
                attrs: vec![CellValue::Int64(x * 10)],
                system_from_ms: sys,
                valid_from_ms: 0,
                valid_until_ms: OPEN_UPPER,
            },
        )
        .await
        .unwrap();
}

async fn surrogate_of(
    engine: &ArrayEngineState,
    s: &Arc<PagedbStorageMem>,
    name: &str,
    x: i64,
) -> nodedb_types::Surrogate {
    engine
        .read_coord(s, name, &[CoordValue::Int64(x)], i64::MAX - 1)
        .await
        .unwrap()
        .expect("live cell")
        .surrogate
}

async fn binding_rows(s: &Arc<PagedbStorageMem>, name: &str) -> usize {
    let mut prefix = b"surrogate\0".to_vec();
    prefix.extend_from_slice(name.as_bytes());
    prefix.push(0);
    s.scan_prefix(nodedb_types::Namespace::Array, &prefix)
        .await
        .unwrap()
        .len()
}

#[tokio::test]
async fn overwrite_keeps_the_surrogate() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "ow", schema(), None, None)
        .await
        .unwrap();
    put_x(&mut engine, &s, "ow", 1, 100).await;
    let first = surrogate_of(&engine, &s, "ow", 1).await;
    put_x(&mut engine, &s, "ow", 1, 200).await;
    engine.flush(&s, "ow").await.unwrap();
    let older = engine
        .read_coord(&s, "ow", &[CoordValue::Int64(1)], 150)
        .await
        .unwrap()
        .unwrap();
    assert_ne!(first, nodedb_types::Surrogate::ZERO);
    assert_eq!(older.surrogate, first);
    assert_eq!(surrogate_of(&engine, &s, "ow", 1).await, first);
}

#[tokio::test]
async fn distinct_coordinates_get_distinct_nonzero_surrogates() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "d", schema(), None, None)
        .await
        .unwrap();
    put_x(&mut engine, &s, "d", 1, 100).await;
    put_x(&mut engine, &s, "d", 2, 100).await;
    let a = surrogate_of(&engine, &s, "d", 1).await;
    let b = surrogate_of(&engine, &s, "d", 2).await;
    assert_ne!(a, nodedb_types::Surrogate::ZERO);
    assert_ne!(b, nodedb_types::Surrogate::ZERO);
    assert_ne!(a, b);
}

#[tokio::test]
async fn reopen_after_flush_never_reuses_a_surrogate() {
    let s = storage().await;
    let (s1, s2) = {
        let mut engine = ArrayEngineState::open(&s).await.unwrap();
        engine
            .create_array(&s, "r", schema(), None, None)
            .await
            .unwrap();
        put_x(&mut engine, &s, "r", 1, 100).await;
        put_x(&mut engine, &s, "r", 2, 100).await;
        engine.flush(&s, "r").await.unwrap();
        (
            surrogate_of(&engine, &s, "r", 1).await,
            surrogate_of(&engine, &s, "r", 2).await,
        )
    };

    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    put_x(&mut engine, &s, "r", 3, 200).await;
    put_x(&mut engine, &s, "r", 1, 200).await;
    engine.flush(&s, "r").await.unwrap();
    let s3 = surrogate_of(&engine, &s, "r", 3).await;
    assert_ne!(s3, s1);
    assert_ne!(s3, s2);
    assert_ne!(s3, nodedb_types::Surrogate::ZERO);
    assert_eq!(surrogate_of(&engine, &s, "r", 1).await, s1);
    assert_eq!(surrogate_of(&engine, &s, "r", 2).await, s2);
}

#[tokio::test]
async fn put_after_delete_reuses_the_surrogate() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "pd", schema(), None, None)
        .await
        .unwrap();
    put_x(&mut engine, &s, "pd", 4, 100).await;
    let before = surrogate_of(&engine, &s, "pd", 4).await;
    engine
        .delete_cell("pd", vec![CoordValue::Int64(4)], 200)
        .unwrap();
    engine.flush(&s, "pd").await.unwrap();
    put_x(&mut engine, &s, "pd", 4, 300).await;
    assert_eq!(surrogate_of(&engine, &s, "pd", 4).await, before);
}

#[tokio::test]
async fn delete_array_removes_binding_keys() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "gone", schema(), None, None)
        .await
        .unwrap();
    put_x(&mut engine, &s, "gone", 1, 100).await;
    put_x(&mut engine, &s, "gone", 2, 100).await;
    engine.flush(&s, "gone").await.unwrap();
    assert_eq!(binding_rows(&s, "gone").await, 2);
    engine.delete_array(&s, "gone").await.unwrap();
    assert_eq!(binding_rows(&s, "gone").await, 0);
}

#[tokio::test]
async fn surrogate_bitmap_scan_returns_the_bound_ids() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "bm", schema(), None, None)
        .await
        .unwrap();
    put_x(&mut engine, &s, "bm", 1, 100).await;
    put_x(&mut engine, &s, "bm", 5, 100).await;
    engine.flush(&s, "bm").await.unwrap();
    put_x(&mut engine, &s, "bm", 9, 200).await;
    let mut expected = roaring::RoaringBitmap::new();
    for x in [1, 5, 9] {
        expected.insert(surrogate_of(&engine, &s, "bm", x).await.as_u32());
    }
    let got = engine
        .surrogate_bitmap_scan(&s, "bm", vec![None], i64::MAX - 1)
        .await
        .unwrap();
    assert_eq!(got, expected);
    assert_eq!(got.len(), 3);
    assert!(!got.contains(0));
}

#[tokio::test]
async fn bindings_of_a_exclude_array_a_colon_b() {
    let s = storage().await;
    let (in_a, in_ab) = {
        let mut engine = ArrayEngineState::open(&s).await.unwrap();
        engine
            .create_array(&s, "a", schema(), None, None)
            .await
            .unwrap();
        engine
            .create_array(&s, "a:b", schema(), None, None)
            .await
            .unwrap();
        put_x(&mut engine, &s, "a", 1, 100).await;
        put_x(&mut engine, &s, "a:b", 1, 100).await;
        put_x(&mut engine, &s, "a:b", 2, 100).await;
        engine.flush(&s, "a").await.unwrap();
        engine.flush(&s, "a:b").await.unwrap();
        (
            surrogate_of(&engine, &s, "a", 1).await,
            surrogate_of(&engine, &s, "a:b", 1).await,
        )
    };
    assert_ne!(in_a, in_ab, "one counter covers every array");
    assert_eq!(binding_rows(&s, "a").await, 1);
    assert_eq!(binding_rows(&s, "a:b").await, 2);

    let engine = ArrayEngineState::open(&s).await.unwrap();
    assert_eq!(surrogate_of(&engine, &s, "a", 1).await, in_a);
    assert_eq!(surrogate_of(&engine, &s, "a:b", 1).await, in_ab);
}

#[tokio::test]
async fn create_array_refuses_a_name_with_nul() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    assert!(
        engine
            .create_array(&s, "a\0b", schema(), None, None)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn failed_put_binds_no_surrogate() {
    let s = storage().await;
    let mut engine = ArrayEngineState::open(&s).await.unwrap();
    engine
        .create_array(&s, "f", schema(), None, None)
        .await
        .unwrap();
    let err = engine
        .put_cell(
            &s,
            "f",
            CellWrite {
                coord: vec![CoordValue::Int64(-1)],
                attrs: vec![CellValue::Int64(1)],
                system_from_ms: 100,
                valid_from_ms: 0,
                valid_until_ms: OPEN_UPPER,
            },
        )
        .await;
    assert!(err.is_err());
    put_x(&mut engine, &s, "f", 1, 100).await;
    assert_eq!(
        surrogate_of(&engine, &s, "f", 1).await,
        nodedb_types::Surrogate::new(1)
    );
}
