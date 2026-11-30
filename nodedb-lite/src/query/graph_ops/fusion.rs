// SPDX-License-Identifier: Apache-2.0

//! RagFusion: vector search → BFS graph expansion → RRF ranking.
//!
//! Supported combinations:
//! - Three-source (vector + BM25 text + graph expansion): activated when
//!   `bm25_query` and `bm25_field` are both `Some`.
//! - Two-source (vector + graph expansion): `bm25_query` is `None`.
//! - Degenerate (pure vector top-k): `expansion_depth == 0` and no BM25.

use crate::engine::vector::VectorIndexKey;
use std::sync::{Arc, Mutex};

use nodedb_graph::traversal::DEFAULT_MAX_VISITED;
use nodedb_graph::{CsrIndex, Direction};
use nodedb_query::fusion::{FusedResult, RankedResult, reciprocal_rank_fusion_weighted};
use nodedb_types::TextSearchParams;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::crdt::CrdtEngine;
use crate::engine::fts::search::{TextSearchRequest, run_text_search};
use crate::engine::fts::state::FtsState;
use crate::engine::graph::published::{CsrMap, csr_view_for_collection};
use crate::engine::vector::VectorState;
use crate::engine::vector::search::{
    AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search,
};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// Parameters of a `GraphOp::RagFusion` query.
pub struct RagFusionSpec<'a> {
    pub query_vector: &'a [f32],
    pub vector_field: &'a str,
    pub vector_top_k: usize,
    pub edge_label: Option<&'a str>,
    pub direction: Direction,
    pub expansion_depth: usize,
    pub final_top_k: usize,
    pub rrf_k: (f64, f64),
    pub rrf_k_triple: Option<(f64, f64, f64)>,
    pub bm25_query: Option<&'a str>,
    pub bm25_field: Option<&'a str>,
}

enum FusionCsrSource<'a> {
    Live(&'a CsrMap),
    Overlay(Option<Arc<CsrIndex>>),
}

/// Execute a `GraphOp::RagFusion` against the Lite engine state.
pub async fn rag_fusion<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    fts_state: &Arc<FtsState>,
    csr_map: &CsrMap,
    collection: &str,
    spec: RagFusionSpec<'_>,
) -> Result<QueryResult, LiteError> {
    rag_fusion_with(
        vector_state,
        crdt,
        fts_state,
        FusionCsrSource::Live(csr_map),
        collection,
        spec,
    )
    .await
}

/// Execute `GraphOp::RagFusion` using a resolved overlay CSR index (for
/// transaction block reads).
pub(crate) async fn rag_fusion_overlay<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    fts_state: &Arc<FtsState>,
    csr: Option<Arc<CsrIndex>>,
    collection: &str,
    spec: RagFusionSpec<'_>,
) -> Result<QueryResult, LiteError> {
    rag_fusion_with(
        vector_state,
        crdt,
        fts_state,
        FusionCsrSource::Overlay(csr),
        collection,
        spec,
    )
    .await
}

async fn rag_fusion_with<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    fts_state: &Arc<FtsState>,
    csr_source: FusionCsrSource<'_>,
    collection: &str,
    spec: RagFusionSpec<'_>,
) -> Result<QueryResult, LiteError> {
    let RagFusionSpec {
        query_vector,
        vector_field,
        vector_top_k,
        edge_label,
        direction,
        expansion_depth,
        final_top_k,
        rrf_k,
        rrf_k_triple,
        bm25_query,
        bm25_field,
    } = spec;
    // Pure vector degenerate path: no expansion and no BM25.
    if expansion_depth == 0 && bm25_query.is_none() {
        return pure_vector_path(
            vector_state,
            crdt,
            collection,
            vector_field,
            query_vector,
            final_top_k,
        )
        .await;
    }

    let index_key = VectorIndexKey::new(collection, vector_field);

    // Step 1: ANN vector search.
    let vector_results = run_vector_search(
        vector_state,
        crdt,
        VectorSearchRequest {
            index_key: &index_key,
            collection,
            query: query_vector,
            k: vector_top_k,
            filter: SearchFilter::default(),
            tuning: AnnTuning::default(),
            skip_payload_fetch: true, // RRF only needs IDs
        },
    )
    .await
    .map_err(|e| LiteError::Query(e.to_string()))?;

    let vector_ranked: Vec<RankedResult> = vector_results
        .iter()
        .enumerate()
        .map(|(rank, r)| RankedResult {
            document_id: r.id.clone(),
            rank,
            score: r.distance,
            source: "vector",
        })
        .collect();

    // Step 2: Optional BM25 text search.
    let bm25_ranked: Option<Vec<RankedResult>> = match (bm25_query, bm25_field) {
        (Some(q), Some(field)) => {
            let text_results = run_text_search(
                fts_state,
                crdt,
                TextSearchRequest {
                    collection,
                    field,
                    query: q,
                    top_k: vector_top_k,
                    params: &TextSearchParams::default(),
                    allowed_ids: None,
                },
            )?;
            let ranked: Vec<RankedResult> = text_results
                .iter()
                .enumerate()
                .map(|(rank, r)| RankedResult {
                    document_id: r.id.clone(),
                    rank,
                    score: r.distance,
                    source: "bm25",
                })
                .collect();
            Some(ranked)
        }
        _ => None,
    };

    // Step 3: BFS graph expansion from vector-result node IDs.
    let expansion_ranked: Vec<RankedResult> = if expansion_depth > 0 {
        let csr_opt = match csr_source {
            FusionCsrSource::Live(csr_map) => csr_view_for_collection(csr_map, collection)?,
            FusionCsrSource::Overlay(csr) => csr,
        };

        if let Some(csr) = csr_opt.as_deref() {
            let starts: Vec<&str> = vector_results.iter().map(|r| r.id.as_str()).collect();
            let max_vis = expansion_depth
                .saturating_mul(vector_top_k)
                .max(DEFAULT_MAX_VISITED);
            let expanded = csr.traverse_bfs(
                nodedb_graph::BfsParams {
                    start_nodes: &starts,
                    label_filter: edge_label.as_slice(),
                    direction,
                    max_depth: expansion_depth,
                    max_visited: max_vis,
                    frontier_bitmap: None,
                },
                None,
            );

            // Rank expanded nodes; skip nodes that were already vector results.
            let vector_ids: std::collections::HashSet<&str> =
                vector_results.iter().map(|r| r.id.as_str()).collect();

            expanded
                .into_iter()
                .filter(|id| !vector_ids.contains(id.as_str()))
                .enumerate()
                .map(|(rank, id)| RankedResult {
                    document_id: id,
                    rank,
                    score: 0.0,
                    source: "graph",
                })
                .collect()
        } else {
            Vec::new()
        }
    } else {
        Vec::new()
    };

    // Step 4: RRF merge.
    let fused: Vec<FusedResult> = match bm25_ranked {
        Some(bm25) if !bm25.is_empty() => {
            // Three-source fusion.
            let (kv, kt, kg) = rrf_k_triple.unwrap_or((rrf_k.0, rrf_k.1, rrf_k.0));
            reciprocal_rank_fusion_weighted(
                &[vector_ranked, bm25, expansion_ranked],
                &[kv, kt, kg],
                final_top_k,
            )
        }
        _ => {
            // Two-source fusion: vector + graph.
            if expansion_ranked.is_empty() {
                reciprocal_rank_fusion_weighted(&[vector_ranked], &[rrf_k.0], final_top_k)
            } else {
                reciprocal_rank_fusion_weighted(
                    &[vector_ranked, expansion_ranked],
                    &[rrf_k.0, rrf_k.1],
                    final_top_k,
                )
            }
        }
    };

    let rows: Vec<Vec<Value>> = fused
        .into_iter()
        .map(|f| vec![Value::String(f.document_id), Value::Float(f.rrf_score)])
        .collect();

    Ok(QueryResult {
        columns: vec!["surrogate".to_string(), "score".to_string()],
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// Pure vector top-k path — no graph expansion, no BM25.
async fn pure_vector_path<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    collection: &str,
    vector_field: &str,
    query_vector: &[f32],
    final_top_k: usize,
) -> Result<QueryResult, LiteError> {
    let index_key = VectorIndexKey::new(collection, vector_field);

    let results = run_vector_search(
        vector_state,
        crdt,
        VectorSearchRequest {
            index_key: &index_key,
            collection,
            query: query_vector,
            k: final_top_k,
            filter: SearchFilter::default(),
            tuning: AnnTuning::default(),
            skip_payload_fetch: true,
        },
    )
    .await
    .map_err(|e| LiteError::Query(e.to_string()))?;

    let rows: Vec<Vec<Value>> = results
        .into_iter()
        .map(|r| vec![Value::String(r.id), Value::Float(r.distance as f64)])
        .collect();

    Ok(QueryResult {
        columns: vec!["surrogate".to_string(), "score".to_string()],
        rows,
        rows_affected: 0,
        command: None,
    })
}

#[cfg(test)]
#[path = "fusion_tests.rs"]
mod tests;
