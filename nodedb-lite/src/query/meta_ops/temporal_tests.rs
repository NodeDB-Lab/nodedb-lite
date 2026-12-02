// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};

use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::value::Value;

use crate::PagedbStorageDefault;
use crate::engine::array::engine::ArrayEngineState;
use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::htap::HtapBridge;
use crate::engine::strict::StrictEngine;
use crate::engine::vector::VectorState;
use crate::query::engine::{LiteQueryEngine, LiteQueryEngineParams};

use super::*;

fn make_engine(storage: Arc<PagedbStorageDefault>) -> LiteQueryEngine<PagedbStorageDefault> {
    let crdt = Arc::new(Mutex::new(
        CrdtEngine::new(1).expect("CrdtEngine::new failed in test"),
    ));
    let governor = crate::query::engine::test_governor();
    let strict = Arc::new(StrictEngine::new(Arc::clone(&storage)));
    let columnar = Arc::new(ColumnarEngine::new(
        Arc::clone(&storage),
        crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
    ));
    let htap = Arc::new(HtapBridge::new());
    let timeseries = Arc::new(Mutex::new(
        crate::engine::timeseries::engine::TimeseriesEngine::new(),
    ));
    let vector_state = Arc::new(VectorState::new(
        Arc::clone(&storage),
        50,
        crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
    ));
    let array_state = Arc::new(tokio::sync::Mutex::new(ArrayEngineState::new()));
    let fts_state = Arc::new(FtsState::new(Arc::clone(&governor)));
    let spatial = Arc::new(Mutex::new(
        crate::engine::spatial::SpatialIndexManager::new(crate::query::engine::test_scoped_memory(
            &governor,
            nodedb_mem::EngineId::Spatial,
        )),
    ));
    LiteQueryEngine::new(LiteQueryEngineParams {
        crdt,
        strict,
        columnar,
        htap,
        storage,
        timeseries,
        vector_state,
        array_state,
        fts_state,
        sparse_state: Arc::new(crate::engine::sparse_vector::SparseVectorState::new()),
        spatial,
        csr: Arc::new(Mutex::new(std::collections::HashMap::new())),
        governor,
        kv_local: crate::query::engine::test_kv_local(),
    })
}

#[tokio::test]
async fn strict_bitemporal_purge_removes_superseded_rows() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        PagedbStorageDefault::open(
            dir.path().join("test.pagedb"),
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap(),
    );
    let engine = make_engine(Arc::clone(&storage));

    // Create a bitemporal strict collection.
    let user_cols = vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("name", ColumnType::String),
    ];
    let schema = StrictSchema::new_bitemporal(user_cols).unwrap();
    engine
        .strict
        .create_collection("users", schema)
        .await
        .unwrap();

    // Insert a row. The engine stamps slot 0 with a system-time ordinal.
    let now = crate::runtime::now_millis_i64();
    let row = vec![
        Value::Integer(now),           // __system_from_ms
        Value::Integer(0),             // __valid_from_ms
        Value::Integer(i64::MAX),      // __valid_until_ms
        Value::Integer(42),            // id
        Value::String("alice".into()), // name
    ];
    engine
        .strict
        .insert(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "users",
            &row,
        )
        .await
        .unwrap();

    // Delete the row — records a history supersession entry.
    engine
        .strict
        .delete(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "users",
            &Value::Integer(42),
        )
        .await
        .unwrap();

    // Purge with a cutoff far in the future — must remove the superseded entry.
    let far_future: i64 = 9_999_999_999_999;
    let result = handle_temporal_purge_document_strict(&engine, 0, "users", far_future)
        .await
        .unwrap();

    assert!(
        result.rows_affected >= 1,
        "expected rows_affected >= 1, got {}",
        result.rows_affected
    );
}

#[tokio::test]
async fn strict_non_bitemporal_purge_returns_zero() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        PagedbStorageDefault::open(
            dir.path().join("test.pagedb"),
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap(),
    );
    let engine = make_engine(Arc::clone(&storage));

    let cols = vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()];
    let schema = StrictSchema::new(cols).unwrap();
    engine
        .strict
        .create_collection("plain", schema)
        .await
        .unwrap();

    let result = handle_temporal_purge_document_strict(&engine, 0, "plain", 9_999_999_999)
        .await
        .unwrap();
    assert_eq!(result.rows_affected, 0);
}

#[tokio::test]
async fn columnar_non_bitemporal_purge_returns_zero() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        PagedbStorageDefault::open(
            dir.path().join("test.pagedb"),
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap(),
    );
    let engine = make_engine(Arc::clone(&storage));

    let schema = nodedb_types::columnar::ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
    ])
    .unwrap();
    engine
        .columnar
        .create_collection(
            "metrics",
            schema,
            nodedb_types::columnar::ColumnarProfile::Plain,
            false,
        )
        .await
        .unwrap();

    let result = handle_temporal_purge_columnar(&engine, 0, "metrics", 9_999_999_999)
        .await
        .unwrap();
    assert_eq!(result.rows_affected, 0);
}

#[tokio::test]
async fn columnar_bitemporal_purge_removes_tombstoned_segments() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        PagedbStorageDefault::open(
            dir.path().join("test.pagedb"),
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap(),
    );
    let engine = make_engine(Arc::clone(&storage));

    let schema = nodedb_types::columnar::ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("val", ColumnType::Int64),
    ])
    .unwrap();
    engine
        .columnar
        .create_collection(
            "events",
            schema,
            nodedb_types::columnar::ColumnarProfile::Plain,
            true,
        )
        .await
        .unwrap();

    // Insert and flush a row so a segment exists.
    engine
        .columnar
        .insert(
            "events",
            &[
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Integer(100),
            ],
            1_000,
        )
        .await
        .unwrap();
    engine.columnar.flush_collection("events").await.unwrap();

    // Delete the row: its version ends and stays as history.
    engine
        .columnar
        .delete("events", &Value::Integer(1), 2_000)
        .await
        .unwrap();

    // A bitemporal collection keeps its history through compaction.
    assert!(
        !engine
            .columnar
            .try_compact_collection("events")
            .await
            .unwrap()
    );
    assert_eq!(engine.columnar.row_count("events").expect("row count"), 1);

    // The audit purge at a far-future cutoff removes the ended version
    // and the segment it emptied.
    let result = handle_temporal_purge_columnar(&engine, 0, "events", 9_999_999_999_999)
        .await
        .unwrap();

    assert_eq!(result.rows_affected, 1, "the ended version is purged");
    assert_eq!(engine.columnar.row_count("events").expect("row count"), 0);
}

#[tokio::test]
async fn graph_non_bitemporal_purge_returns_zero() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        PagedbStorageDefault::open(
            dir.path().join("test.pagedb"),
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap(),
    );
    let engine = make_engine(Arc::clone(&storage));

    // Collection "social" has no bitemporal flag set — returns 0.
    let result = handle_temporal_purge_edge_store(&engine, 0, "social", 9_999_999_999)
        .await
        .unwrap();
    assert_eq!(result.rows_affected, 0);
}

#[tokio::test]
async fn strict_bitemporal_purge_cutoff_before_deletion_retains_history() {
    let dir = tempfile::tempdir().unwrap();
    let storage = Arc::new(
        PagedbStorageDefault::open(
            dir.path().join("test.pagedb"),
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap(),
    );
    let engine = make_engine(Arc::clone(&storage));

    let user_cols = vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()];
    let schema = StrictSchema::new_bitemporal(user_cols).unwrap();
    engine
        .strict
        .create_collection("users2", schema)
        .await
        .unwrap();

    let now = crate::runtime::now_millis_i64();
    let row = vec![
        Value::Integer(now),
        Value::Integer(0),
        Value::Integer(i64::MAX),
        Value::Integer(99),
    ];
    engine
        .strict
        .insert(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "users2",
            &row,
        )
        .await
        .unwrap();
    engine
        .strict
        .delete(
            crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
            "users2",
            &Value::Integer(99),
        )
        .await
        .unwrap();

    // Purge with a cutoff of 1 ms (in the past) — should retain everything.
    let result = handle_temporal_purge_document_strict(&engine, 0, "users2", 1)
        .await
        .unwrap();

    assert_eq!(
        result.rows_affected, 0,
        "cutoff before deletion should retain history"
    );
}
