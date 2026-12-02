// SPDX-License-Identifier: Apache-2.0
//! GraphRAG fusion and MATCH-pattern `GraphOp` arms.

use std::sync::Arc;

use crate::query::engine::LiteQueryEngine;
use crate::query::graph_ops::{fusion, match_engine};
use crate::storage::engine::StorageEngine;

use super::dispatch::GraphFut;

pub(super) fn rag_fusion<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &str,
    args: fusion::RagFusionSpec<'_>,
) -> GraphFut<'a> {
    let vector_state = Arc::clone(&engine.vector_state);
    let crdt = Arc::clone(&engine.crdt);
    let fts_state = Arc::clone(&engine.fts_state);
    let live = Arc::clone(&engine.csr);
    let memory = super::scope::graph_memory(engine);
    let collection = collection.to_owned();
    let query_vector = args.query_vector.to_vec();
    let vector_top_k = args.vector_top_k;
    let edge_label = args.edge_label.map(str::to_owned);
    let direction = args.direction;
    let expansion_depth = args.expansion_depth;
    let final_top_k = args.final_top_k;
    let rrf_k = args.rrf_k;
    let rrf_k_triple = args.rrf_k_triple;
    let vector_field = args.vector_field.to_owned();
    let bm25_query = args.bm25_query.map(str::to_owned);
    let bm25_field = args.bm25_field.map(str::to_owned);
    Box::pin(async move {
        // A block's own edge writes join the expansion.
        let spec = fusion::RagFusionSpec {
            query_vector: &query_vector,
            vector_field: &vector_field,
            vector_top_k,
            edge_label: edge_label.as_deref(),
            direction,
            expansion_depth,
            final_top_k,
            rrf_k,
            rrf_k_triple,
            bm25_query: bm25_query.as_deref(),
            bm25_field: bm25_field.as_deref(),
        };
        if let Some(block) = crate::query::txn::scope::scoped_block()
            && let Some(overlay) = crate::query::txn::graph::overlay_map(&block, &live, &memory)?
        {
            let csr = overlay
                .lock()
                .map_err(|_| crate::error::LiteError::LockPoisoned)?
                .get(collection.as_str())
                .cloned();
            return fusion::rag_fusion_overlay(
                &vector_state,
                &crdt,
                &fts_state,
                csr,
                collection.as_str(),
                spec,
            )
            .await;
        }
        fusion::rag_fusion(
            &vector_state,
            &crdt,
            &fts_state,
            &live,
            collection.as_str(),
            spec,
        )
        .await
    })
}

pub(super) fn graph_match<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    query: &[u8],
    frontier_bitmap: Option<&nodedb_types::SurrogateBitmap>,
) -> GraphFut<'a> {
    let live = Arc::clone(&engine.csr);
    let memory = super::scope::graph_memory(engine);
    let crdt = Arc::clone(&engine.crdt);
    let query = query.to_vec();
    let frontier_bitmap = frontier_bitmap.cloned();
    Box::pin(async move {
        // A block's own edge writes join the pattern's graph.
        if let Some(block) = crate::query::txn::scope::scoped_block()
            && let Some(overlay) = crate::query::txn::graph::overlay_map(&block, &live, &memory)?
        {
            let map = overlay
                .lock()
                .map_err(|_| crate::error::LiteError::LockPoisoned)?;
            return match_engine::graph_match_in_map(
                &map,
                &query,
                frontier_bitmap.as_ref(),
                Some(&crdt),
            );
        }
        match_engine::graph_match(&live, &query, frontier_bitmap.as_ref(), Some(&crdt)).await
    })
}
