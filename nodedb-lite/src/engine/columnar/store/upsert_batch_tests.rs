// SPDX-License-Identifier: Apache-2.0
//! Atomic mixed UPSERT batches, complete identities, and durable outcomes.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nodedb_columnar::VersionCut;
use nodedb_types::{
    Namespace, Value,
    columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema},
};

use super::{segment_test_storage::SegmentFaultStorage, state::ColumnarEngine};
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::{
    error::LiteError,
    query::engine::{test_governor, test_scoped_memory},
    storage::engine::StorageEngine,
};

/// An input row: the three audit cells are null, so the store stamps them.
fn row(id: i64, amount: i64) -> Vec<Value> {
    vec![
        Value::Null,
        Value::Null,
        Value::Null,
        Value::String("tenant".into()),
        Value::Integer(id),
        Value::Integer(amount),
    ]
}

/// The row the store keeps for `row(id, amount)` written at `stamp`.
fn stored(stamp: i64, id: i64, amount: i64) -> Vec<Value> {
    let mut values = row(id, amount);
    values[0] = Value::Integer(stamp);
    values[1] = Value::Integer(i64::MIN);
    values[2] = Value::Integer(i64::MAX);
    values
}

async fn setup() -> (
    Arc<SegmentFaultStorage>,
    Arc<ColumnarEngine<SegmentFaultStorage>>,
) {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let engine = ColumnarEngine::new(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("tenant", ColumnType::String).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("amount", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema, ColumnarProfile::Plain, true)
        .await
        .expect("collection");
    (storage, Arc::new(engine))
}

fn add_incoming(incoming: &[Value], stored: Option<&[Value]>) -> Result<Vec<Value>, LiteError> {
    let Some(stored) = stored else {
        return Ok(incoming.to_vec());
    };
    let (Value::Integer(prior), Value::Integer(delta)) = (&stored[5], &incoming[5]) else {
        return Err(LiteError::BadRequest {
            detail: "amount must be an integer".into(),
        });
    };
    let mut result = stored.to_vec();
    result[5] = Value::Integer(prior + delta);
    Ok(result)
}

#[tokio::test]
async fn mixed_upsert_batch_reads_each_segment_once_and_observes_earlier_rows() {
    let (storage, engine) = setup().await;
    engine
        .insert_durable_batch(
            "c",
            vec![row(1, 10), row(2, 20)],
            false,
            false,
            SystemStamp::At(10),
        )
        .await
        .expect("initial rows");
    engine.flush_collection("c").await.expect("flush");
    storage.segment_reads.store(0, Ordering::SeqCst);
    let calls = AtomicUsize::new(0);
    let incoming = vec![row(1, 3), row(2, 4), row(3, 30), row(1, 5)];
    let written = engine
        .upsert_batch_with(
            "c",
            &incoming,
            SystemStamp::At(100),
            |index, proposed, prior| {
                assert_eq!(calls.fetch_add(1, Ordering::SeqCst), index);
                if index == 3 {
                    assert_eq!(prior, Some(stored(100, 1, 13).as_slice()));
                }
                add_incoming(proposed, prior)
            },
        )
        .await
        .expect("batch");
    assert_eq!(
        written,
        [
            stored(100, 1, 13),
            stored(101, 2, 24),
            stored(102, 3, 30),
            stored(103, 1, 18)
        ]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(storage.segment_reads.load(Ordering::SeqCst), 1);
    let versions = engine
        .scan_versions("c", VersionCut::All)
        .await
        .expect("versions");
    for (stamp, values) in [
        (100, stored(100, 1, 13)),
        (101, stored(101, 2, 24)),
        (102, stored(102, 3, 30)),
        (103, stored(103, 1, 18)),
    ] {
        assert!(
            versions
                .iter()
                .any(|row| row.sys_from == stamp && row.values == values)
        );
    }
    let governor = test_governor();
    let restored = ColumnarEngine::restore(
        Arc::clone(&storage),
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    let mut actual = restored.list_rows("c").await.expect("rows");
    actual.sort_by_key(|row| match row[4] {
        Value::Integer(id) => id,
        _ => 0,
    });
    assert_eq!(
        actual,
        [stored(103, 1, 18), stored(101, 2, 24), stored(102, 3, 30)]
    );
}

#[tokio::test]
async fn late_upsert_resolver_error_preserves_the_entire_source_and_handle() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(1, 10), 10)
        .await
        .expect("initial row");
    let before = storage
        .get(Namespace::Columnar, b"c:state")
        .await
        .expect("state");
    let input = [row(1, 3), row(2, 20), row(3, 30)];
    let calls = AtomicUsize::new(0);
    let error = engine
        .upsert_batch_with(
            "c",
            &input,
            SystemStamp::At(100),
            |index, incoming, stored| {
                calls.fetch_add(1, Ordering::SeqCst);
                if index == 2 {
                    return Err(LiteError::BadRequest {
                        detail: "third row resolver refused its incoming value".into(),
                    });
                }
                add_incoming(incoming, stored)
            },
        )
        .await
        .expect_err("late error");
    assert!(matches!(error, LiteError::BadRequest { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 3);
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        [stored(10, 1, 10)]
    );
    assert_eq!(
        storage
            .get(Namespace::Columnar, b"c:state")
            .await
            .expect("state"),
        before
    );
    assert_eq!(
        engine
            .scan_versions("c", VersionCut::All)
            .await
            .expect("history")
            .len(),
        1
    );
    engine
        .upsert_batch_with(
            "c",
            &[row(2, 20)],
            SystemStamp::At(200),
            |_, incoming, _| Ok(incoming.to_vec()),
        )
        .await
        .expect("healthy retry");
    assert_eq!(engine.live_row_count("c").expect("count"), 2);
}

#[tokio::test]
async fn complete_key_assignment_error_rolls_back_earlier_upsert_rows() {
    let (_, engine) = setup().await;
    engine
        .insert("c", &row(1, 10), 10)
        .await
        .expect("initial row");
    let error = engine
        .upsert_batch_with(
            "c",
            &[row(1, 1), row(2, 2)],
            SystemStamp::At(100),
            |index, incoming, prior| {
                let mut next = add_incoming(incoming, prior)?;
                if index == 1 {
                    next[3] = Value::String("other tenant".into());
                }
                Ok(next)
            },
        )
        .await
        .expect_err("complete key change");
    assert!(matches!(error, LiteError::Unsupported { .. }));
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        [stored(10, 1, 10)]
    );
}

#[tokio::test]
async fn upsert_batch_ordinal_overflow_precedes_resolvers_and_mutation() {
    let (_, engine) = setup().await;
    let calls = AtomicUsize::new(0);
    let error = engine
        .upsert_batch_with(
            "c",
            &[row(1, 1), row(2, 2)],
            SystemStamp::At(i64::MAX),
            |_, incoming, _| {
                calls.fetch_add(1, Ordering::SeqCst);
                Ok(incoming.to_vec())
            },
        )
        .await
        .expect_err("ordinal overflow");
    assert!(matches!(error, LiteError::ProgramLimitExceeded { .. }));
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(engine.list_rows("c").await.expect("rows").is_empty());
}

#[tokio::test]
async fn flushed_upsert_preimages_preserve_declared_native_cell_types() {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let engine = ColumnarEngine::new(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    );
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Uuid).with_primary_key(),
        ColumnDef::required("amount", ColumnType::Decimal(None)),
        ColumnDef::required("embedding", ColumnType::Vector(2)),
    ])
    .expect("schema");
    engine
        .create_collection("typed", schema, ColumnarProfile::Plain, true)
        .await
        .expect("collection");
    let original = vec![
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Uuid("01020304-0506-0708-090a-0b0c0d0e0f10".into()),
        Value::Decimal(rust_decimal::Decimal::new(125, 2)),
        Value::Array(vec![Value::Float(0.5), Value::Float(1.0)]),
    ];
    let with_stamp = |row: &[Value], stamp: i64| {
        let mut row = row.to_vec();
        row[0] = Value::Integer(stamp);
        row[1] = Value::Integer(i64::MIN);
        row[2] = Value::Integer(i64::MAX);
        row
    };
    engine
        .insert("typed", &original, 10)
        .await
        .expect("initial row");
    engine.flush_collection("typed").await.expect("flush");
    let mut incoming = original.clone();
    incoming[4] = Value::Decimal(rust_decimal::Decimal::new(200, 2));
    let stored_original = with_stamp(&original, 10);
    let values = engine
        .upsert_batch_with(
            "typed",
            &[incoming.clone()],
            SystemStamp::At(100),
            |_, _, stored| {
                assert_eq!(stored, Some(stored_original.as_slice()));
                Ok(incoming.clone())
            },
        )
        .await
        .expect("upsert");
    assert_eq!(values, [with_stamp(&incoming, 100)]);
}

#[tokio::test]
async fn mixed_upsert_source_receipt_covers_every_row() {
    for mode in [1, 2] {
        let (storage, engine) = setup().await;
        engine
            .insert("c", &row(1, 10), 10)
            .await
            .expect("initial row");
        storage.source_error.store(mode, Ordering::SeqCst);
        let result = engine
            .upsert_batch_with(
                "c",
                &[row(1, 5), row(2, 20)],
                SystemStamp::At(100),
                |_, incoming, prior| add_incoming(incoming, prior),
            )
            .await;
        assert_eq!(result.is_ok(), mode == 2);
        storage.source_error.store(0, Ordering::SeqCst);
        let mut rows = engine.list_rows("c").await.expect("rows");
        rows.sort_by_key(|row| match row[4] {
            Value::Integer(id) => id,
            _ => 0,
        });
        let expected = if mode == 2 {
            vec![stored(100, 1, 15), stored(101, 2, 20)]
        } else {
            vec![stored(10, 1, 10)]
        };
        assert_eq!(rows, expected);
        let governor = test_governor();
        let restored = ColumnarEngine::restore(
            storage,
            test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        )
        .await
        .expect("restore");
        let mut restored_rows = restored.list_rows("c").await.expect("restored rows");
        restored_rows.sort_by_key(|row| match row[4] {
            Value::Integer(id) => id,
            _ => 0,
        });
        assert_eq!(restored_rows, expected);
    }
}

#[tokio::test]
async fn mixed_upsert_queue_admission_precedes_source_publication() {
    let (storage, mut engine) = setup().await;
    let queue = Arc::new(
        crate::sync::outbound::ColumnarOutbound::open_with_cap(storage, 2)
            .await
            .expect("queue"),
    );
    Arc::get_mut(&mut engine)
        .expect("exclusive engine")
        .set_outbound(Arc::clone(&queue));
    engine
        .insert("c", &row(1, 10), 10)
        .await
        .expect("initial row");
    let result = engine
        .upsert_batch_with(
            "c",
            &[row(1, 5), row(2, 20)],
            SystemStamp::At(100),
            |_, incoming, prior| add_incoming(incoming, prior),
        )
        .await;
    assert!(result.is_err());
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        [stored(10, 1, 10)]
    );
    assert_eq!(queue.len().await.expect("queue length"), 1);
    assert_eq!(
        engine
            .scan_versions("c", VersionCut::All)
            .await
            .expect("versions")
            .len(),
        1
    );
}

#[tokio::test]
async fn canceled_flushed_preimage_read_releases_the_batch_candidate() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(1, 10), 10)
        .await
        .expect("initial row");
    engine.flush_collection("c").await.expect("flush");
    storage.pause_segment_read.store(true, Ordering::SeqCst);
    let input = [row(1, 5), row(2, 20)];
    let mut work = Box::pin(engine.upsert_batch_with(
        "c",
        &input,
        SystemStamp::At(100),
        |_, incoming, prior| add_incoming(incoming, prior),
    ));
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::select! {
            result = &mut work => panic!("batch completed before paused read: {result:?}"),
            () = storage.read_entered.notified() => {}
        }
    })
    .await
    .expect("read paused");
    drop(work);
    let candidate = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        engine.prepare_mutation("c"),
    )
    .await
    .expect("lease released")
    .expect("candidate");
    drop(candidate);
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        [stored(10, 1, 10)]
    );
}

#[tokio::test]
async fn unknown_mixed_upsert_outcome_fences_the_collection_until_reopen() {
    let (storage, engine) = setup().await;
    engine
        .insert("c", &row(1, 10), 10)
        .await
        .expect("initial row");
    storage.source_error.store(3, Ordering::SeqCst);
    let input = [row(1, 5), row(2, 20)];
    assert!(
        engine
            .upsert_batch_with("c", &input, SystemStamp::At(100), |_, incoming, prior| {
                add_incoming(incoming, prior)
            })
            .await
            .is_err()
    );
    assert!(engine.list_rows("c").await.is_err());
    assert!(
        engine
            .upsert_batch_with("c", &input, SystemStamp::At(200), |_, incoming, _| {
                Ok(incoming.to_vec())
            })
            .await
            .is_err()
    );
    engine.commits.signal_close();
    tokio::time::timeout(std::time::Duration::from_secs(5), engine.commits.drain())
        .await
        .expect("retained candidate drains");
    storage.source_error.store(0, Ordering::SeqCst);
    let governor = test_governor();
    let restored = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    let mut rows = restored.list_rows("c").await.expect("rows");
    rows.sort_by_key(|row| match row[4] {
        Value::Integer(id) => id,
        _ => 0,
    });
    assert_eq!(rows, [stored(100, 1, 15), stored(101, 2, 20)]);
}
