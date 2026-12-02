// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::engine::fts::ordinal_admission::{OrdinalAdmission, SystemStamp};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

#[tokio::test]
async fn complete_key_conflicts_read_the_bound_row_before_and_after_flush() {
    let storage = std::sync::Arc::new(
        crate::PagedbStorageMem::open_in_memory()
            .await
            .expect("storage"),
    );
    let governor = crate::query::engine::test_governor();
    let memory =
        crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
    let engine = ColumnarEngine::new(storage, memory);
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("tenant", ColumnType::String).with_primary_key(),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("n", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("composite", schema, ColumnarProfile::Plain, true)
        .await
        .expect("create");
    let row = |id, n| {
        vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::String("same".into()),
            Value::Integer(id),
            Value::Integer(n),
        ]
    };
    engine
        .insert("composite", &row(1, 10), 1)
        .await
        .expect("first");
    engine
        .insert("composite", &row(2, 20), 2)
        .await
        .expect("second");
    for flush in [false, true] {
        if flush {
            engine.flush_collection("composite").await.expect("flush");
        }
        let proposed = row(2, 3);
        let written = engine
            .upsert_with(
                "composite",
                &proposed,
                SystemStamp::Fresh(OrdinalAdmission::for_tests()),
                |stored| {
                    let mut stored = stored.expect("stored complete key").to_vec();
                    assert_eq!(stored[4], Value::Integer(2));
                    let Value::Integer(n) = stored[5] else {
                        panic!("integer n")
                    };
                    stored[5] = Value::Integer(n + 3);
                    Ok(stored)
                },
            )
            .await
            .expect("upsert");
        assert_eq!(
            written[1..3],
            [Value::Integer(i64::MIN), Value::Integer(i64::MAX)]
        );
        assert_eq!(written[3..], row(2, if flush { 26 } else { 23 })[3..]);
    }
    let mut rows = engine.list_rows("composite").await.expect("rows");
    rows.sort_by_key(|row| match row[4] {
        Value::Integer(id) => id,
        _ => 0,
    });
    assert_eq!(
        rows[0],
        vec![
            Value::Integer(1),
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::String("same".into()),
            Value::Integer(1),
            Value::Integer(10),
        ]
    );
    assert_eq!(rows[1][3..], row(2, 26)[3..]);
    assert_eq!(rows.len(), 2);
    let error = engine
        .upsert_with(
            "composite",
            &row(2, 0),
            SystemStamp::Fresh(OrdinalAdmission::for_tests()),
            |stored| {
                let mut row = stored.expect("stored").to_vec();
                row[3] = Value::String("changed".into());
                Ok(row)
            },
        )
        .await
        .expect_err("complete key change");
    assert!(matches!(error, LiteError::Unsupported { .. }));
    assert_eq!(engine.list_rows("composite").await.expect("rows").len(), 2);
}

#[tokio::test]
async fn segment_assignment_holds_the_collection_lease_until_publication() {
    use super::super::segment_test_storage::SegmentFaultStorage;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = crate::query::engine::test_governor();
    let memory =
        crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
    let engine = ColumnarEngine::new(Arc::clone(&storage), memory);
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("n", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("counts", schema, ColumnarProfile::Plain, true)
        .await
        .expect("create");
    engine
        .insert(
            "counts",
            &[
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Integer(10),
            ],
            crate::runtime::next_system_ordinal(OrdinalAdmission::for_tests()),
        )
        .await
        .expect("initial row");
    engine.flush_collection("counts").await.expect("flush");
    storage.pause_segment_read.store(true, Ordering::SeqCst);
    let calls = AtomicUsize::new(0);
    let incoming = [
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Integer(1),
        Value::Integer(0),
    ];
    let upsert = engine.upsert_with(
        "counts",
        &incoming,
        SystemStamp::Fresh(OrdinalAdmission::for_tests()),
        |stored| {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                stored.map(|row| row[1..].to_vec()),
                Some(vec![
                    Value::Integer(i64::MIN),
                    Value::Integer(i64::MAX),
                    Value::Integer(1),
                    Value::Integer(10)
                ])
            );
            Ok(vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Integer(21),
            ])
        },
    );
    let intervening = async {
        storage.read_entered.notified().await;
        let mut next = Box::pin(engine.prepare_mutation("counts"));
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut next)
                .await
                .is_err()
        );
        storage.resume_read.notify_one();
        let prepared = next.await.expect("next candidate");
        let stored = prepared
            .candidate
            .mutation
            .lookup_memtable_row_by_pk(
                &prepared
                    .candidate
                    .mutation
                    .encode_pk_from_row(&incoming)
                    .expect("key"),
            )
            .expect("row");
        assert_eq!(
            stored.map(|row| row[1..].to_vec()),
            Some(vec![
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX),
                Value::Integer(1),
                Value::Integer(21)
            ])
        );
        drop(prepared);
    };
    let (written, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(upsert, intervening)
    })
    .await
    .expect("paused read completes");
    assert_eq!(
        written.expect("upsert")[1..],
        [
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(1),
            Value::Integer(21)
        ]
    );
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let rows = engine
        .scan_versions("counts", nodedb_columnar::VersionCut::Current)
        .await
        .expect("current rows");
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].values[1..],
        [
            Value::Integer(i64::MIN),
            Value::Integer(i64::MAX),
            Value::Integer(1),
            Value::Integer(21)
        ]
    );
}
