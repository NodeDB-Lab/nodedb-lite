// SPDX-License-Identifier: Apache-2.0
//! Canonical native identities and exact point hydration across flush and reopen.

use super::{segment_test_storage::SegmentFaultStorage, state::ColumnarEngine};
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::query::engine::{test_governor, test_scoped_memory};
use nodedb_types::{
    Value,
    columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema},
};
use std::sync::Arc;

#[tokio::test]
async fn canonical_keys_separate_display_collisions_and_hydrate_exact_native_cells() {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let engine = ColumnarEngine::new(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("a", ColumnType::String).with_primary_key(),
        ColumnDef::required("b", ColumnType::String).with_primary_key(),
        ColumnDef::required("n", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("d", ColumnType::Decimal(None)).with_primary_key(),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema.clone(), ColumnarProfile::Plain, true)
        .await
        .expect("collection");
    let row = |a: &str, b: &str, n: i64, decimal: &str| {
        vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::String(a.into()),
            Value::String(b.into()),
            Value::Integer(n),
            Value::Decimal(decimal.parse().expect("decimal")),
        ]
    };
    let rows = vec![
        row("a:b", "c", i64::MAX - 1, "1.00001"),
        row("a", "b:c", i64::MAX - 1, "1.00001"),
        row("a:b", "c", i64::MAX, "1.00001"),
        row("a:b", "c", i64::MAX - 1, "1.00002"),
    ];
    let stored_schema = engine.schema("c").expect("schema read").expect("schema");
    assert_eq!(
        crate::engine::index_integration::row_id(&stored_schema.columns, &rows[0]),
        crate::engine::index_integration::row_id(&stored_schema.columns, &rows[1])
    );
    let stored_rows = rows
        .iter()
        .zip(100..)
        .map(|(row, stamp)| {
            let mut stored = row.clone();
            stored[0] = Value::Integer(stamp);
            stored[1] = Value::Integer(i64::MIN);
            stored[2] = Value::Integer(i64::MAX);
            stored
        })
        .collect::<Vec<_>>();
    engine
        .insert_durable_batch("c", rows.clone(), false, false, SystemStamp::At(100))
        .await
        .expect("rows");
    let ids = rows
        .iter()
        .map(|row| engine.storage_id_for_row("c", row).expect("identity"))
        .collect::<Vec<_>>();
    let unique = ids.iter().collect::<std::collections::HashSet<_>>();
    assert_eq!(unique.len(), rows.len());
    for ((id, row), stored) in ids.iter().zip(&rows).zip(&stored_rows) {
        assert_eq!(
            engine
                .storage_id_for_key("c", &row[3..])
                .expect("complete key"),
            *id
        );
        assert_eq!(
            engine
                .get_by_storage_id("c", id)
                .await
                .expect("memtable hydrate"),
            Some(stored.clone())
        );
    }
    assert!(engine.get_by_storage_id("c", "a:b:c").await.is_err());
    engine.flush_collection("c").await.expect("flush");
    let restored = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    for (id, stored) in ids.iter().zip(&stored_rows) {
        assert_eq!(
            restored
                .get_by_storage_id("c", id)
                .await
                .expect("flushed hydrate"),
            Some(stored.clone())
        );
    }
}

#[test]
fn a_composite_row_key_encodes_as_the_row_it_names() {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("region", ColumnType::String).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("x", ColumnType::Int64),
    ])
    .expect("schema");
    let row = vec![
        Value::String("eu".into()),
        Value::Integer(1),
        Value::Integer(10),
    ];
    let key = super::identity::key_of_row(&schema.columns, &row);
    assert_eq!(
        key,
        Value::Array(vec![Value::String("eu".into()), Value::Integer(1)])
    );
    let mutation = nodedb_columnar::MutationEngine::new("c".into(), schema.clone());
    assert_eq!(
        mutation.encode_key(&key).expect("key"),
        super::identity::encoded_key(&schema, &row).expect("row key")
    );
}

#[test]
fn a_one_column_row_key_is_the_column_value() {
    let columns = vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("x", ColumnType::Int64),
    ];
    let row = vec![Value::Integer(7), Value::Integer(70)];
    assert_eq!(
        super::identity::key_of_row(&columns, &row),
        Value::Integer(7)
    );
}
