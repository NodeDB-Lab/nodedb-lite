// SPDX-License-Identifier: Apache-2.0
//! Fresh SQL stamps and preserved physical version cells.

use super::{segment_test_storage::SegmentFaultStorage, state::ColumnarEngine};
use crate::engine::fts::ordinal_admission::{OrdinalAdmission, SystemStamp};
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
    (storage, engine)
}

/// A row in stored order: `_ts_system`, `_ts_valid_from`, `_ts_valid_until`, `id`, `amount`.
fn row(stamp: i64, amount: i64) -> Vec<Value> {
    vec![
        Value::Integer(stamp),
        Value::Integer(25),
        Value::Integer(50),
        Value::Integer(1),
        Value::Integer(amount),
    ]
}

#[tokio::test]
async fn fresh_upsert_refreshes_system_cells_before_generated_evaluation() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(10, 3), 10)
        .await
        .expect("initial row");
    engine.flush_collection("c").await.expect("flush");
    let mut candidate = engine.prepare_mutation("c").await.expect("candidate");
    let mut stamps = Vec::new();
    let written = candidate
        .upsert_fresh_batch_with(
            storage.as_ref(),
            "c",
            &[row(-1, 5), row(-2, 7)],
            OrdinalAdmission::for_tests(),
            |_, incoming, stamp| {
                let mut values = incoming.to_vec();
                values[0] = Value::Integer(stamp);
                Ok(values)
            },
            |_, incoming, prior, stamp| {
                let prior = prior.expect("current candidate row");
                assert!(stamp > prior[0].as_i64().expect("prior stamp"));
                stamps.push(stamp);
                let mut values = prior.to_vec();
                values[4] = incoming[4].clone();
                Ok(values)
            },
        )
        .await
        .expect("resolve");
    assert!(stamps[1] > stamps[0]);
    for (values, stamp) in written.iter().zip(&stamps) {
        assert_eq!(values[0], Value::Integer(*stamp));
        assert_eq!(&values[1..3], &[Value::Integer(25), Value::Integer(50)]);
    }
    engine
        .commit_prepared("c", candidate, &written)
        .await
        .expect("commit");
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        vec![row(stamps[1], 7)]
    );
}

#[tokio::test]
async fn physical_upsert_stamps_the_system_cell_and_keeps_explicit_valid_bounds() {
    let (_, engine) = setup().await;
    let values = row(123, 4);
    let written = engine
        .upsert_batch_with(
            "c",
            std::slice::from_ref(&values),
            SystemStamp::At(100),
            |_, incoming, _| Ok(incoming.to_vec()),
        )
        .await
        .expect("physical row");
    assert_eq!(written, vec![row(100, 4)]);
    let versions = engine
        .scan_versions("c", nodedb_columnar::VersionCut::Current)
        .await
        .expect("versions");
    assert_eq!(versions[0].sys_from, 100);
}

#[tokio::test]
async fn fresh_upsert_rejects_exhausted_key_ordinal_before_resolving() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(i64::MAX, 3), i64::MAX)
        .await
        .expect("initial row");
    let mut candidate = engine.prepare_mutation("c").await.expect("candidate");
    let mut calls = 0;
    let error = candidate
        .upsert_fresh_batch_with(
            storage.as_ref(),
            "c",
            &[row(0, 5)],
            OrdinalAdmission::for_tests(),
            |_, incoming, _| Ok(incoming.to_vec()),
            |_, incoming, _, _| {
                calls += 1;
                Ok(incoming.to_vec())
            },
        )
        .await
        .expect_err("exhausted ordinal");
    assert!(matches!(error, LiteError::ProgramLimitExceeded { .. }));
    assert_eq!(calls, 0);
    drop(candidate);
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        vec![row(i64::MAX, 3)]
    );
}

#[tokio::test]
async fn generated_keys_materialize_once_above_deleted_flushed_highwater() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(i64::MAX - 10, 3), i64::MAX - 10)
        .await
        .expect("future row");
    let mut removed = engine.prepare_mutation("c").await.expect("candidate");
    removed
        .delete_row("c", &row(i64::MAX - 10, 3), i64::MAX - 7)
        .expect("delete");
    engine
        .commit_prepared("c", removed, &[])
        .await
        .expect("commit delete");
    engine.flush_collection("c").await.expect("flush ended row");
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    let mut generated = 0;
    let mut resolved = 0;
    let values = prepared
        .upsert_fresh_batch_with(
            storage.as_ref(),
            "c",
            &[row(0, 5), row(0, 7)],
            OrdinalAdmission::for_tests(),
            |index, incoming, stamp| {
                generated += 1;
                assert_eq!(stamp, i64::MAX - 6 + index as i64);
                let mut values = incoming.to_vec();
                values[3] = Value::Integer(stamp);
                values[0] = Value::Integer(stamp);
                Ok(values)
            },
            |_, incoming, prior, stamp| {
                resolved += 1;
                assert!(prior.is_none());
                assert_eq!(incoming[3], Value::Integer(stamp));
                Ok(incoming.to_vec())
            },
        )
        .await
        .expect("generated key rows");
    assert_eq!((generated, resolved), (2, 2));
    engine
        .commit_prepared("c", prepared, &values)
        .await
        .expect("commit rows");
    assert_eq!(engine.list_rows("c").await.expect("rows"), values);
}

#[tokio::test]
async fn fresh_run_offset_overflow_precedes_incoming_materialization() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(i64::MAX - 2, 3), i64::MAX - 2)
        .await
        .expect("future row");
    let mut candidate = engine.prepare_mutation("c").await.expect("candidate");
    let mut calls = 0;
    let error = candidate
        .upsert_fresh_batch_with(
            storage.as_ref(),
            "c",
            &[row(0, 1), row(0, 2), row(0, 3)],
            OrdinalAdmission::for_tests(),
            |_, incoming, _| {
                calls += 1;
                Ok(incoming.to_vec())
            },
            |_, incoming, _, _| Ok(incoming.to_vec()),
        )
        .await
        .expect_err("run overflow");
    assert!(matches!(error, LiteError::ProgramLimitExceeded { .. }));
    assert_eq!(calls, 0);
}
