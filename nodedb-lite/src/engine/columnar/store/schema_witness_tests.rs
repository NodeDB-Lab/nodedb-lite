// SPDX-License-Identifier: Apache-2.0
//! Retained segment schema witnesses across schema changes and reopen.

use super::{segment_test_storage::SegmentFaultStorage, state::ColumnarEngine};
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::{
    error::LiteError,
    query::engine::{test_governor, test_scoped_memory},
};
use nodedb_types::{
    Value,
    columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema},
};
use std::sync::Arc;

async fn setup() -> (
    Arc<SegmentFaultStorage>,
    ColumnarEngine<SegmentFaultStorage>,
) {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let engine = ColumnarEngine::new(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("amount", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema, ColumnarProfile::Plain, true)
        .await
        .expect("collection");
    engine
        .insert(
            "c",
            &[
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Integer(10),
            ],
            10,
        )
        .await
        .expect("row");
    engine.flush_collection("c").await.expect("flush");
    (storage, engine)
}

#[tokio::test]
async fn flushed_preimage_uses_retained_schema_after_add_and_reopen() {
    let (storage, engine) = setup().await;
    engine
        .alter_add_column("c", ColumnDef::nullable("later", ColumnType::String))
        .await
        .expect("add column");
    let governor = test_governor();
    let engine = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    let row = vec![
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Integer(1),
        Value::Integer(15),
        Value::String("added".into()),
    ];
    let written = engine
        .upsert_batch_with(
            "c",
            std::slice::from_ref(&row),
            SystemStamp::At(20),
            |_, incoming, prior| {
                assert_eq!(
                    prior,
                    Some(
                        [
                            Value::Integer(10),
                            Value::Integer(i64::MIN),
                            Value::Integer(i64::MAX),
                            Value::Integer(1),
                            Value::Integer(10),
                            Value::Null
                        ]
                        .as_slice()
                    )
                );
                Ok(incoming.to_vec())
            },
        )
        .await
        .expect("resolve");
    assert_eq!(
        written,
        vec![vec![
            Value::Integer(20),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(1),
            Value::Integer(15),
            Value::String("added".into()),
        ]]
    );
}

#[tokio::test]
async fn contradictory_retained_schema_precedes_resolver_and_source_writes() {
    let (storage, engine) = setup().await;
    let live = engine.lookup("c").expect("state");
    ColumnarEngine::<SegmentFaultStorage>::lock_state(&live)
        .expect("lock")
        .segments[0]
        .written_schema
        .columns[4]
        .column_type = ColumnType::String;
    let mut calls = 0;
    let mut candidate = engine.prepare_mutation("c").await.expect("candidate");
    let error = candidate
        .upsert_batch_with(
            storage.as_ref(),
            "c",
            &[vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Integer(15),
            ]],
            SystemStamp::At(20),
            |_, incoming, _| {
                calls += 1;
                Ok(incoming.to_vec())
            },
        )
        .await
        .expect_err("contradictory schema");
    assert!(matches!(error, LiteError::Storage { .. }));
    assert_eq!(calls, 0);
    drop(candidate);
    let governor = test_governor();
    let restored = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    assert_eq!(
        restored.list_rows("c").await.expect("rows"),
        vec![vec![
            Value::Integer(10),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(1),
            Value::Integer(10),
        ]]
    );
}
