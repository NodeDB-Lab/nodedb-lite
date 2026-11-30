// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, Mutex};

use nodedb_graph::Direction;

use super::RagFusionSpec;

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

async fn make_engine() -> LiteQueryEngine<PagedbStorageMem> {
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
async fn rag_fusion_pure_vector_empty_index() {
    let engine = make_engine().await;
    let result = super::rag_fusion(
        &engine.vector_state,
        &engine.crdt,
        &engine.fts_state,
        &engine.csr,
        "col",
        RagFusionSpec {
            query_vector: &[1.0_f32, 0.0, 0.0, 0.0],
            vector_field: "",
            vector_top_k: 5,
            edge_label: None,
            direction: Direction::Out,
            expansion_depth: 0,
            final_top_k: 5,
            rrf_k: (60.0, 60.0),
            rrf_k_triple: None,
            bm25_query: None,
            bm25_field: None,
        },
    )
    .await
    .expect("pure vector path must not error on empty index");
    assert!(result.rows.is_empty());
    assert_eq!(result.columns[0], "surrogate");
}

#[tokio::test]
async fn rag_fusion_two_source_empty_graph() {
    let engine = make_engine().await;
    let result = super::rag_fusion(
        &engine.vector_state,
        &engine.crdt,
        &engine.fts_state,
        &engine.csr,
        "col",
        RagFusionSpec {
            query_vector: &[1.0_f32, 0.0, 0.0, 0.0],
            vector_field: "",
            vector_top_k: 5,
            edge_label: Some("KNOWS"),
            direction: Direction::Out,
            expansion_depth: 2,
            final_top_k: 5,
            rrf_k: (60.0, 60.0),
            rrf_k_triple: None,
            bm25_query: None,
            bm25_field: None,
        },
    )
    .await
    .expect("two-source path must not error");
    assert!(result.rows.is_empty());
}

#[tokio::test]
async fn rag_fusion_three_source_returns_correct_columns() {
    let engine = make_engine().await;
    engine
        .fts_state
        .manager
        .lock()
        .expect("fts lock")
        .index_field("col", "content", "d1", "retrieval augmented generation")
        .expect("index update must succeed");
    let result = super::rag_fusion(
        &engine.vector_state,
        &engine.crdt,
        &engine.fts_state,
        &engine.csr,
        "col",
        RagFusionSpec {
            query_vector: &[1.0_f32, 0.0, 0.0, 0.0],
            vector_field: "",
            vector_top_k: 5,
            edge_label: Some("KNOWS"),
            direction: Direction::Out,
            expansion_depth: 2,
            final_top_k: 5,
            rrf_k: (60.0, 60.0),
            rrf_k_triple: Some((60.0, 60.0, 60.0)),
            bm25_query: Some("what is retrieval"),
            bm25_field: Some("content"),
        },
    )
    .await
    .expect("three-source path must not error");
    assert_eq!(result.columns[0], "surrogate");
    assert_eq!(result.columns[1], "score");
}

#[tokio::test]
async fn rag_fusion_on_an_unindexed_text_field_is_an_error() {
    let engine = make_engine().await;
    engine
        .fts_state
        .manager
        .lock()
        .expect("fts lock")
        .index_field("col", "title", "d1", "retrieval augmented generation")
        .expect("index update must succeed");
    let err = super::rag_fusion(
        &engine.vector_state,
        &engine.crdt,
        &engine.fts_state,
        &engine.csr,
        "col",
        RagFusionSpec {
            query_vector: &[1.0_f32, 0.0, 0.0, 0.0],
            vector_field: "",
            vector_top_k: 5,
            edge_label: Some("KNOWS"),
            direction: Direction::Out,
            expansion_depth: 2,
            final_top_k: 5,
            rrf_k: (60.0, 60.0),
            rrf_k_triple: Some((60.0, 60.0, 60.0)),
            bm25_query: Some("what is retrieval"),
            bm25_field: Some("content"),
        },
    )
    .await
    .expect_err("an unindexed text field must fail the fusion");
    assert!(matches!(err, LiteError::TextIndexMissing { .. }), "{err:?}");
}

#[test]
fn rrf_k60_rank0_beats_rank1() {
    let k = 60.0_f64;
    let rank0 = 1.0 / (k + 0.0 + 1.0);
    let rank1 = 1.0 / (k + 1.0 + 1.0);
    assert!(rank0 > rank1, "rank-0 must beat rank-1 in RRF");
}
