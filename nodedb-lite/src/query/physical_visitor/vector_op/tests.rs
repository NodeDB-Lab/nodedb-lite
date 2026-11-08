// SPDX-License-Identifier: Apache-2.0

use crate::engine::vector::VectorIndexKey;
use std::sync::Arc;

use nodedb_physical::physical_plan::VectorOp;
use nodedb_types::result::QueryResult;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

/// Build a bare-name `QualifiedCollection` for the single-database Lite tests.
pub(crate) fn qc(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

use crate::PagedbStorageMem;
use crate::engine::array::ArrayEngineState;
use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::FtsState;
use crate::engine::htap::HtapBridge;
use crate::engine::strict::StrictEngine;
use crate::engine::vector::VectorState;
use crate::error::LiteError;
use crate::query::engine::{LiteQueryEngine, LiteQueryEngineParams};

pub(crate) async fn make_engine() -> LiteQueryEngine<PagedbStorageMem> {
    use std::sync::Mutex;
    let storage = Arc::new(
        PagedbStorageMem::open_in_memory()
            .await
            .expect("in-memory pagedb"),
    );
    let governor = crate::query::engine::test_governor();
    let crdt = Arc::new(Mutex::new(CrdtEngine::new(1).expect("CrdtEngine init")));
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
        100,
        crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
    ));
    let array_state = Arc::new(tokio::sync::Mutex::new(
        ArrayEngineState::open(&storage)
            .await
            .expect("ArrayEngineState::open"),
    ));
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
async fn vector_op_seal_returns_bad_request() {
    let engine = make_engine().await;
    let op = VectorOp::Seal {
        collection: qc("col"),
        field_name: String::new(),
    };
    match super::execute_vector_op(&engine, &op) {
        Err(LiteError::BadRequest { detail }) => {
            assert!(
                detail.contains("segmentless") || detail.contains("Lite"),
                "expected 'segmentless' or 'Lite' in message, got: {detail}"
            );
        }
        Err(other) => panic!("expected BadRequest, got Err({other})"),
        Ok(_) => panic!("expected BadRequest, got Ok"),
    }
}

pub(crate) async fn run_op(
    engine: &LiteQueryEngine<PagedbStorageMem>,
    op: VectorOp,
) -> QueryResult {
    super::execute_vector_op(engine, &op)
        .unwrap_or_else(|e| panic!("execute_vector_op failed synchronously: {e}"))
        .await
        .unwrap_or_else(|e| panic!("vector op future failed: {e}"))
}

pub(crate) fn sparse_insert(doc_id: &str, entries: Vec<(u32, f32)>) -> VectorOp {
    VectorOp::SparseInsert {
        collection: qc("col"),
        field_name: "sparse".to_string(),
        doc_id: doc_id.to_string(),
        entries,
    }
}

#[tokio::test]
async fn vector_op_multi_vector_score_search_returns_bad_request() {
    let engine = make_engine().await;
    let op = VectorOp::MultiVectorScoreSearch {
        collection: qc("col"),
        field_name: String::new(),
        query_vector: vec![1.0, 2.0],
        top_k: 5,
        ef_search: 0,
        mode: "max_sim".to_string(),
        system_time: nodedb_types::SystemTimeScope::Current,
    };
    match super::execute_vector_op(&engine, &op) {
        Err(LiteError::BadRequest { detail }) => {
            assert!(
                detail.contains("ColBERT") || detail.contains("Lite"),
                "expected ColBERT or Lite in message, got: {detail}"
            );
        }
        Err(other) => panic!("expected BadRequest, got Err({other})"),
        Ok(_) => panic!("expected BadRequest, got Ok"),
    }
}

#[tokio::test]
async fn vector_op_insert_routes_to_vector_insert_impl() {
    let engine = make_engine().await;
    let op = VectorOp::Insert {
        collection: qc("col"),
        vector: vec![1.0f32, 0.0, 0.0, 0.0],
        dim: 4,
        field_name: String::new(),
        surrogate: Surrogate::new(1u32),
        pk_bytes: None,
        provenance: None,
    };
    let fut = super::execute_vector_op(&engine, &op)
        .unwrap_or_else(|e| panic!("execute_vector_op should not fail synchronously: {e}"));
    let result = fut.await.expect("Insert should succeed");
    assert_eq!(result.rows_affected, 1);
    let indices = engine.vector_state.hnsw_indices.lock().unwrap();
    let idx = indices
        .get(&VectorIndexKey::new("col", ""))
        .expect("index 'col' should exist");
    assert_eq!(idx.len(), 1, "HNSW index should have exactly one node");
}

#[tokio::test]
async fn vector_op_delete_by_vector_id_round_trip() {
    let engine = make_engine().await;
    // Insert first.
    let insert_op = VectorOp::Insert {
        collection: qc("col"),
        vector: vec![1.0f32, 0.0, 0.0, 0.0],
        dim: 4,
        field_name: String::new(),
        surrogate: Surrogate::new(42u32),
        pk_bytes: None,
        provenance: None,
    };
    super::execute_vector_op(&engine, &insert_op)
        .unwrap()
        .await
        .unwrap();

    // The HNSW node id for the first insert is 0.
    let delete_op = VectorOp::Delete {
        collection: qc("col"),
        vector_id: 0u32,
    };
    let result = super::execute_vector_op(&engine, &delete_op)
        .unwrap()
        .await
        .expect("Delete should succeed");
    assert_eq!(result.rows_affected, 1);

    let indices = engine.vector_state.hnsw_indices.lock().unwrap();
    let idx = indices
        .get(&VectorIndexKey::new("col", ""))
        .expect("index 'col' must still exist");
    assert_eq!(
        idx.live_count(),
        0,
        "no live nodes should remain after delete"
    );
}
