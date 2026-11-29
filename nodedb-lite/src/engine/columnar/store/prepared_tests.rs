// SPDX-License-Identifier: Apache-2.0
//! Prepared source outcomes, queue admission, and retained candidates.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_columnar::VersionCut;
use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

use super::segment_test_storage::SegmentFaultStorage;
use super::state::ColumnarEngine;
use crate::engine::columnar::TruncateEnd;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::query::engine::{test_governor, test_scoped_memory};
use crate::sync::outbound::{ColumnarOutbound, PendingColumnarDeleteOp, PendingColumnarEntry};

/// An input row: the three audit cells are null, so the store stamps them.
fn row(id: i64, value: i64) -> Vec<Value> {
    vec![
        Value::Null,
        Value::Null,
        Value::Null,
        Value::Integer(id),
        Value::Integer(value),
    ]
}

/// The row the store keeps for `row(id, value)` written at `stamp`.
fn stored(stamp: i64, id: i64, value: i64) -> Vec<Value> {
    vec![
        Value::Integer(stamp),
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Integer(id),
        Value::Integer(value),
    ]
}

/// The row the outbound queue sends Origin for `stored(_, id, value)`. Origin
/// stamps `_ts_system` and refuses a sync write that names it.
fn sent(id: i64, value: i64) -> Vec<Value> {
    vec![
        Value::Integer(i64::MIN),
        Value::Integer(i64::MAX),
        Value::Integer(id),
        Value::Integer(value),
    ]
}

async fn setup(
    cap: Option<usize>,
) -> (
    Arc<SegmentFaultStorage>,
    Arc<ColumnarEngine<SegmentFaultStorage>>,
    Option<Arc<ColumnarOutbound<SegmentFaultStorage>>>,
) {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let memory = test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
    let mut engine = ColumnarEngine::new(Arc::clone(&storage), memory);
    let queue = if let Some(cap) = cap {
        let queue = Arc::new(
            ColumnarOutbound::open_with_cap(Arc::clone(&storage), cap)
                .await
                .expect("queue"),
        );
        engine.set_outbound(Arc::clone(&queue));
        Some(queue)
    } else {
        None
    };
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("c", schema, ColumnarProfile::Plain, true)
        .await
        .expect("create");
    (storage, Arc::new(engine), queue)
}

#[tokio::test]
async fn source_and_queue_share_precommit_and_postcommit_outcomes() {
    for sync in [false, true] {
        for mode in [1, 2] {
            let (storage, engine, queue) = setup(sync.then_some(10)).await;
            storage.source_error.store(mode, Ordering::SeqCst);
            let result = engine.insert("c", &row(1, 10), 100).await;
            assert_eq!(result.is_ok(), mode == 2);
            let expected = if mode == 2 {
                vec![stored(100, 1, 10)]
            } else {
                Vec::new()
            };
            assert_eq!(engine.list_rows("c").await.expect("rows"), expected);
            if let Some(queue) = queue {
                assert_eq!(
                    queue.len().await.expect("queue count"),
                    u64::from(mode == 2)
                );
            }
            storage.source_error.store(0, Ordering::SeqCst);
            let governor = test_governor();
            let restored = ColumnarEngine::restore(
                Arc::clone(&storage),
                test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
            )
            .await
            .expect("restore");
            assert_eq!(
                restored.list_rows("c").await.expect("restored rows"),
                expected
            );
        }
    }
}

#[tokio::test]
async fn queue_capacity_and_row_encoding_leave_the_source_unchanged() {
    let (_, engine, queue) = setup(Some(1)).await;
    let queue = queue.expect("queue");
    assert!(
        engine
            .insert_durable_batch(
                "c",
                vec![row(1, 10), row(2, 20)],
                false,
                false,
                SystemStamp::At(100)
            )
            .await
            .is_err()
    );
    assert!(engine.list_rows("c").await.expect("rows").is_empty());
    assert_eq!(queue.len().await.expect("count"), 0);
    assert!(
        engine
            .insert_durable_batch(
                "c",
                vec![
                    row(1, 10),
                    vec![
                        Value::Null,
                        Value::Null,
                        Value::Null,
                        Value::Integer(2),
                        Value::String("invalid".into())
                    ]
                ],
                false,
                false,
                SystemStamp::At(100)
            )
            .await
            .is_err()
    );
    assert!(engine.list_rows("c").await.expect("rows").is_empty());
    assert_eq!(queue.len().await.expect("count"), 0);
    engine
        .insert("c", &row(1, 10), 100)
        .await
        .expect("insert after refusal");
}

#[tokio::test]
async fn unknown_outcome_fences_reads_and_writes_until_close() {
    let (storage, engine, queue) = setup(Some(10)).await;
    storage.source_error.store(3, Ordering::SeqCst);
    assert!(engine.insert("c", &row(1, 10), 100).await.is_err());
    assert!(engine.list_rows("c").await.is_err());
    assert!(engine.schema("c").is_err());
    assert!(engine.profile("c").is_err());
    assert!(engine.delete_bitmap("c", 1).is_err());
    assert!(engine.is_bitemporal("c").is_err());
    assert!(engine.collection_names().is_err());
    assert!(engine.row_count("c").is_err());
    assert!(engine.insert("c", &row(2, 20), 200).await.is_err());
    assert!(queue.expect("queue").len().await.is_err());
    engine.commits.signal_close();
    tokio::time::timeout(Duration::from_secs(1), engine.commits.drain())
        .await
        .expect("drain retained candidate");
    storage.source_error.store(0, Ordering::SeqCst);
    let governor = test_governor();
    let restored = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    assert_eq!(
        restored.list_rows("c").await.expect("rows"),
        vec![stored(100, 1, 10)]
    );
}

#[tokio::test]
async fn caller_cancellation_keeps_owned_source_work_until_publication() {
    let (storage, engine, queue) = setup(Some(10)).await;
    storage.pause_source.store(true, Ordering::SeqCst);
    let task_engine = Arc::clone(&engine);
    let task = tokio::spawn(async move { task_engine.insert("c", &row(1, 10), 100).await });
    storage.source_entered.notified().await;
    task.abort();
    assert!(task.await.expect_err("caller cancelled").is_cancelled());
    let next_row = row(2, 20);
    let mut competing = Box::pin(engine.insert("c", &next_row, 200));
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut competing)
            .await
            .is_err()
    );
    storage.resume_source.notify_one();
    tokio::time::timeout(Duration::from_secs(1), competing)
        .await
        .expect("owned work finishes")
        .expect("next insert");
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        vec![stored(100, 1, 10), stored(200, 2, 20)]
    );
    assert_eq!(queue.expect("queue").len().await.expect("count"), 2);
}

#[tokio::test]
async fn accepted_rows_keep_input_ordinals_and_repeated_key_history() {
    let (storage, engine, queue) = setup(Some(10)).await;
    engine.insert("c", &row(1, 10), 10).await.expect("seed");
    let accepted = engine
        .insert_durable_batch(
            "c",
            vec![row(1, 11), row(2, 20), row(2, 21), row(3, 30)],
            true,
            true,
            SystemStamp::At(100),
        )
        .await
        .expect("if absent");
    assert_eq!(accepted, vec![stored(101, 2, 20), stored(103, 3, 30)]);
    let versions = engine
        .scan_versions("c", VersionCut::Current)
        .await
        .expect("versions");
    assert!(
        versions
            .iter()
            .any(|row| row.sys_from == 101 && row.values == stored(101, 2, 20))
    );
    assert!(
        versions
            .iter()
            .any(|row| row.sys_from == 103 && row.values == stored(103, 3, 30))
    );
    engine
        .insert_durable_batch(
            "c",
            vec![row(2, 22), row(2, 23)],
            false,
            false,
            SystemStamp::At(200),
        )
        .await
        .expect("repeated key");
    assert_eq!(queue.expect("queue").len().await.expect("count"), 5);
    let expected = engine
        .scan_versions("c", VersionCut::All)
        .await
        .expect("history");
    let governor = test_governor();
    let restored = ColumnarEngine::restore(
        storage,
        test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    )
    .await
    .expect("restore");
    assert_eq!(
        restored
            .scan_versions("c", VersionCut::All)
            .await
            .expect("restored history"),
        expected
    );
}

#[tokio::test]
async fn candidate_preserves_flush_threshold_and_segment_history() {
    let (_, engine, _) = setup(None).await;
    let live = engine.lookup("c").expect("state");
    ColumnarEngine::<SegmentFaultStorage>::lock_state(&live)
        .expect("lock")
        .mutation
        .memtable_mut()
        .set_flush_threshold(7);
    engine.insert("c", &row(1, 10), 100).await.expect("first");
    engine.flush_collection("c").await.expect("flush");
    engine
        .upsert_with("c", &row(1, 20), SystemStamp::At(200), |_| Ok(row(1, 20)))
        .await
        .expect("upsert");
    {
        let state = ColumnarEngine::<SegmentFaultStorage>::lock_state(&live).expect("lock");
        assert_eq!(state.mutation.memtable().flush_threshold(), 7);
    }
    assert_eq!(
        engine
            .scan_versions("c", VersionCut::At(150))
            .await
            .expect("old row")[0]
            .values,
        stored(100, 1, 10)
    );
}

#[tokio::test]
async fn shutdown_drain_waits_for_source_publication() {
    let (storage, engine, queue) = setup(Some(10)).await;
    storage.pause_source.store(true, Ordering::SeqCst);
    let task_engine = Arc::clone(&engine);
    let task = tokio::spawn(async move { task_engine.insert("c", &row(1, 10), 100).await });
    storage.source_entered.notified().await;
    let mut drain = Box::pin(engine.commits.drain());
    assert!(
        tokio::time::timeout(Duration::from_millis(10), &mut drain)
            .await
            .is_err()
    );
    assert!(engine.insert("c", &row(2, 20), 200).await.is_err());
    storage.resume_source.notify_one();
    tokio::time::timeout(Duration::from_secs(1), drain)
        .await
        .expect("drain");
    task.await.expect("caller task").expect("insert finishes");
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        vec![stored(100, 1, 10)]
    );
    assert_eq!(queue.expect("queue").len().await.expect("count"), 1);
}

#[tokio::test]
async fn maintenance_and_schema_keep_the_published_source_after_absent_commits() {
    let (storage, engine, _) = setup(None).await;
    engine.insert("c", &row(1, 10), 100).await.expect("insert");
    storage.source_error.store(1, Ordering::SeqCst);
    assert!(engine.flush_collection("c").await.is_err());
    assert!(
        engine
            .alter_add_column("c", ColumnDef::nullable("extra", ColumnType::Int64))
            .await
            .is_err()
    );
    assert_eq!(
        engine
            .schema("c")
            .expect("columnar metadata")
            .expect("schema")
            .columns
            .len(),
        5
    );
    let expected = vec![stored(100, 1, 10)];
    assert_eq!(engine.list_rows("c").await.expect("rows"), expected);
    assert!(
        engine
            .truncate(
                "c",
                crate::engine::columnar::TruncateEnd::CloseAt(crate::runtime::next_system_ordinal(
                    crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                )),
            )
            .await
            .is_err()
    );
    assert_eq!(engine.list_rows("c").await.expect("rows"), expected);
    assert!(engine.drop_collection("c").await.is_err());
    assert_eq!(engine.list_rows("c").await.expect("rows"), expected);
}

/// The delete op of a queued entry. Panics on an insert.
fn delete_op(entry: &PendingColumnarEntry) -> &PendingColumnarDeleteOp {
    match entry {
        PendingColumnarEntry::Delete(delete) => &delete.op,
        PendingColumnarEntry::Insert(batch) => panic!("expected a delete, got {batch:?}"),
    }
}

/// The rows of a queued insert entry. Panics on a delete.
fn inserted(entry: &PendingColumnarEntry) -> &[Vec<Value>] {
    match entry {
        PendingColumnarEntry::Insert(batch) => &batch.rows,
        PendingColumnarEntry::Delete(delete) => panic!("expected an insert, got {delete:?}"),
    }
}

async fn queued(queue: &ColumnarOutbound<SegmentFaultStorage>) -> Vec<PendingColumnarEntry> {
    queue
        .drain_batch(100)
        .await
        .expect("drain")
        .into_iter()
        .map(|(_, entry)| entry)
        .collect()
}

#[tokio::test]
async fn a_delete_entry_and_its_row_end_commit_in_one_batch() {
    for mode in [1, 0] {
        let (storage, engine, queue) = setup(Some(10)).await;
        let queue = queue.expect("queue");
        engine.insert("c", &row(1, 10), 100).await.expect("seed");
        let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
        let ended = prepared
            .delete_keys(storage.as_ref(), "c", &[Value::Integer(1)], 200)
            .await
            .expect("delete");
        assert_eq!(ended, vec![stored(100, 1, 10)]);
        storage.source_error.store(mode, Ordering::SeqCst);
        let result = engine.commit_prepared("c", prepared, &[]).await;
        storage.source_error.store(0, Ordering::SeqCst);
        assert_eq!(result.is_ok(), mode == 0);
        let entries = queued(&queue).await;
        if mode == 0 {
            assert!(engine.list_rows("c").await.expect("rows").is_empty());
            assert_eq!(entries.len(), 2);
            assert_eq!(
                delete_op(&entries[1]),
                &PendingColumnarDeleteOp::Keys(vec![Value::Integer(1)])
            );
        } else {
            assert_eq!(
                engine.list_rows("c").await.expect("rows"),
                vec![stored(100, 1, 10)]
            );
            assert_eq!(entries.len(), 1);
            assert_eq!(queue.len().await.expect("count"), 1);
        }
    }
}

#[tokio::test]
async fn a_delete_then_insert_of_one_key_queues_the_delete_then_the_row() {
    let (storage, engine, queue) = setup(Some(10)).await;
    let queue = queue.expect("queue");
    engine.insert("c", &row(1, 10), 100).await.expect("seed");
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    prepared
        .delete_keys(storage.as_ref(), "c", &[Value::Integer(1)], 200)
        .await
        .expect("delete");
    let written = prepared
        .insert_rows("c", vec![row(1, 11)], false, false, SystemStamp::At(300))
        .expect("insert");
    engine
        .commit_prepared("c", prepared, &written)
        .await
        .expect("commit");
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 3);
    assert_eq!(
        delete_op(&entries[1]),
        &PendingColumnarDeleteOp::Keys(vec![Value::Integer(1)])
    );
    assert_eq!(inserted(&entries[2]), &[sent(1, 11)]);
}

#[tokio::test]
async fn an_insert_then_delete_of_one_key_queues_the_delete_alone() {
    let (storage, engine, queue) = setup(Some(10)).await;
    let queue = queue.expect("queue");
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    let written = prepared
        .insert_rows("c", vec![row(2, 20)], false, false, SystemStamp::At(100))
        .expect("insert");
    let ended = prepared
        .delete_keys(storage.as_ref(), "c", &[Value::Integer(2)], 200)
        .await
        .expect("delete");
    assert_eq!(ended.len(), 1);
    engine
        .commit_prepared("c", prepared, &written)
        .await
        .expect("commit");
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(
        delete_op(&entries[0]),
        &PendingColumnarDeleteOp::Keys(vec![Value::Integer(2)])
    );
}

#[tokio::test]
async fn a_key_moving_update_queues_the_old_key_delete_then_the_new_row() {
    let (_, engine, queue) = setup(Some(10)).await;
    let queue = queue.expect("queue");
    engine.insert("c", &row(1, 10), 100).await.expect("seed");
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    let written = prepared
        .update_row("c", &stored(100, 1, 10), row(2, 10), 200)
        .expect("update");
    assert_eq!(written, stored(200, 2, 10));
    engine
        .commit_prepared("c", prepared, std::slice::from_ref(&written))
        .await
        .expect("commit");
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 3);
    assert_eq!(
        delete_op(&entries[1]),
        &PendingColumnarDeleteOp::Keys(vec![Value::Integer(1)])
    );
    assert_eq!(inserted(&entries[2]), &[sent(2, 10)]);
}

#[tokio::test]
async fn a_composite_key_delete_queues_an_array_in_schema_column_order() {
    let storage = Arc::new(SegmentFaultStorage::open().await);
    let governor = test_governor();
    let memory = test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
    let mut engine = ColumnarEngine::new(Arc::clone(&storage), memory);
    let queue = Arc::new(
        ColumnarOutbound::open(Arc::clone(&storage))
            .await
            .expect("queue"),
    );
    engine.set_outbound(Arc::clone(&queue));
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("region", ColumnType::String).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
    ])
    .expect("schema");
    engine
        .create_collection("k", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create");
    let values = vec![
        Value::String("eu".into()),
        Value::Integer(5),
        Value::Integer(7),
    ];
    engine.insert("k", &values, 100).await.expect("seed");
    let key = Value::Array(vec![Value::String("eu".into()), Value::Integer(7)]);
    let mut prepared = engine.prepare_mutation("k").await.expect("candidate");
    let ended = prepared
        .delete_keys(storage.as_ref(), "k", std::slice::from_ref(&key), 200)
        .await
        .expect("delete");
    assert_eq!(ended.len(), 1);
    assert_eq!(prepared.effects()[0].pk, key);
    engine
        .commit_prepared("k", prepared, &[])
        .await
        .expect("commit");
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 2);
    assert_eq!(
        delete_op(&entries[1]),
        &PendingColumnarDeleteOp::Keys(vec![key])
    );
}

#[tokio::test]
async fn a_truncate_then_insert_queues_the_truncate_then_the_row() {
    let (_, engine, queue) = setup(Some(10)).await;
    let queue = queue.expect("queue");
    engine.insert("c", &row(1, 10), 100).await.expect("seed");
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    let written = prepared
        .insert_rows("c", vec![row(2, 20)], false, false, SystemStamp::At(200))
        .expect("pre-truncate insert");
    assert_eq!(written.len(), 1);
    engine
        .truncate_candidate("c", &mut prepared, TruncateEnd::CloseAt(300))
        .await
        .expect("truncate");
    let written = prepared
        .insert_rows("c", vec![row(3, 30)], false, false, SystemStamp::At(400))
        .expect("insert");
    engine
        .commit_prepared("c", prepared, &written)
        .await
        .expect("commit");
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 3);
    assert_eq!(
        delete_op(&entries[1]),
        &PendingColumnarDeleteOp::Truncate {
            erase_history: false
        }
    );
    assert_eq!(inserted(&entries[2]), &[sent(3, 30)]);
}

/// A truncate that erases history queues an erasing truncate entry, and a
/// close queues a plain one. Without sync the erase still applies.
#[tokio::test]
async fn a_history_erasing_truncate_queues_an_erase() {
    let (_, engine, queue) = setup(Some(10)).await;
    let queue = queue.expect("queue");
    engine.insert("c", &row(1, 10), 100).await.expect("seed");
    engine
        .truncate("c", TruncateEnd::Erase)
        .await
        .expect("erase with sync");
    assert!(engine.list_rows("c").await.expect("rows").is_empty());
    assert!(
        engine
            .scan_versions("c", VersionCut::All)
            .await
            .expect("all versions")
            .is_empty()
    );
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 2);
    assert_eq!(
        delete_op(&entries[1]),
        &PendingColumnarDeleteOp::Truncate {
            erase_history: true
        }
    );

    engine.insert("c", &row(2, 20), 200).await.expect("seed");
    let mut prepared = engine.prepare_mutation("c").await.expect("candidate");
    engine
        .truncate_candidate("c", &mut prepared, TruncateEnd::Erase)
        .await
        .expect("erase in a candidate");
    engine
        .truncate_candidate("c", &mut prepared, TruncateEnd::CloseAt(300))
        .await
        .expect("close after the erase");
    engine
        .commit_prepared("c", prepared, &[])
        .await
        .expect("commit");
    engine
        .truncate("c", TruncateEnd::CloseAt(400))
        .await
        .expect("close at");
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 5);
    assert_eq!(
        delete_op(&entries[3]),
        &PendingColumnarDeleteOp::Truncate {
            erase_history: true
        },
        "a close after an erase in one candidate keeps the erase"
    );
    assert_eq!(
        delete_op(&entries[4]),
        &PendingColumnarDeleteOp::Truncate {
            erase_history: false
        }
    );

    let (_, unsynced, _) = setup(None).await;
    unsynced.insert("c", &row(1, 10), 100).await.expect("seed");
    unsynced
        .truncate("c", TruncateEnd::Erase)
        .await
        .expect("erase without sync");
    assert!(unsynced.list_rows("c").await.expect("rows").is_empty());
}

#[tokio::test]
async fn a_drop_removes_the_collections_queued_entries_in_its_batch() {
    for mode in [1, 0] {
        let (storage, engine, queue) = setup(Some(10)).await;
        let queue = queue.expect("queue");
        engine.insert("c", &row(1, 10), 100).await.expect("seed");
        engine.insert("c", &row(2, 20), 101).await.expect("seed");
        storage.source_error.store(mode, Ordering::SeqCst);
        let result = engine.drop_collection("c").await;
        storage.source_error.store(0, Ordering::SeqCst);
        assert_eq!(result.is_ok(), mode == 0);
        let expected = if mode == 0 { 0 } else { 2 };
        assert_eq!(queue.len().await.expect("count"), expected);
        assert_eq!(queued(&queue).await.len(), expected as usize);
    }
}

/// The schema hint of a queued insert entry, decoded.
fn sent_schema(entry: &PendingColumnarEntry) -> ColumnarSchema {
    match entry {
        PendingColumnarEntry::Insert(batch) => {
            zerompk::from_msgpack(&batch.schema_bytes).expect("schema hint")
        }
        PendingColumnarEntry::Delete(delete) => panic!("expected an insert, got {delete:?}"),
    }
}

fn column_names(schema: &ColumnarSchema) -> Vec<&str> {
    schema.columns.iter().map(|c| c.name.as_str()).collect()
}

/// A bitemporal insert queues its row and schema hint without
/// `_ts_system`, and the store keeps the stamped cell. A plain collection
/// queues every column.
#[tokio::test]
async fn a_bitemporal_insert_queues_no_system_time_cell() {
    use nodedb_types::columnar::schema::{TS_VALID_FROM, TS_VALID_UNTIL};

    let (_, engine, queue) = setup(Some(10)).await;
    let queue = queue.expect("queue");
    engine.insert("c", &row(1, 10), 100).await.expect("insert");
    assert_eq!(
        engine.list_rows("c").await.expect("rows"),
        vec![stored(100, 1, 10)]
    );
    let entries = queued(&queue).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(inserted(&entries[0]), &[sent(1, 10)]);
    assert_eq!(
        column_names(&sent_schema(&entries[0])),
        vec![TS_VALID_FROM, TS_VALID_UNTIL, "id", "v"]
    );

    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("schema");
    engine
        .create_collection("p", schema, ColumnarProfile::Plain, false)
        .await
        .expect("create plain");
    let plain = vec![Value::Integer(2), Value::Integer(20)];
    engine.insert("p", &plain, 200).await.expect("insert plain");
    let entries = queued(&queue).await;
    let last = entries.last().expect("plain entry");
    assert_eq!(inserted(last), &[plain]);
    assert_eq!(column_names(&sent_schema(last)), vec!["id", "v"]);
}
