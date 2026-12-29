// SPDX-License-Identifier: Apache-2.0
//! `GraphOp` dispatch entry point for the Lite physical visitor.
//!
//! Exhaustively matches every `GraphOp` variant. Each read binds its
//! `GraphReadScope`: a walk at a cut reads the edge history of a bitemporal
//! collection. `RagFusion` and `Match` read only the live graph.
//! `MatchContinuation`, `MatchVarLenResume`, `BspSuperstep`, and
//! `WccSuperstep` are cross-shard primitives with no single-node equivalent
//! and return `LiteError::Unsupported`.

use std::future::Future;
use std::pin::Pin;

use nodedb_physical::physical_plan::{GraphOp, RagStage};
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::scope::{ReadTarget, require_live};
use super::{analytics, edges, fusion_match, traversal, unsupported};

#[cfg(not(target_arch = "wasm32"))]
pub(in super::super) type GraphFut<'a> =
    Pin<Box<dyn Future<Output = Result<QueryResult, LiteError>> + Send + 'a>>;

#[cfg(target_arch = "wasm32")]
pub(in super::super) type GraphFut<'a> =
    Pin<Box<dyn Future<Output = Result<QueryResult, LiteError>> + 'a>>;

/// Dispatch a `GraphOp` to the correct Lite handler.
#[cfg(test)]
pub(crate) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    op: &GraphOp,
) -> Result<GraphFut<'a>, LiteError> {
    dispatch_admitted(engine, None, op)
}

pub(crate) fn dispatch_admitted<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &GraphOp,
) -> Result<GraphFut<'a>, LiteError> {
    let fut: GraphFut<'a> = match op {
        // The surrogates bind Origin's cross-engine identity. Lite's edge
        // store keys edges by their endpoint names, so it reads neither.
        GraphOp::EdgePut {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            properties,
            src_surrogate: _,
            dst_surrogate: _,
            valid_from_ms,
            valid_until_ms,
        } => edges::edge_put(
            engine,
            permit,
            collection,
            edges::EdgePutFields {
                src_id,
                label,
                dst_id,
                edge_id,
                properties,
                valid_from_ms: *valid_from_ms,
                valid_until_ms: *valid_until_ms,
            },
        ),

        GraphOp::EdgePutBatch { edges: batch_edges } => {
            edges::edge_put_batch(engine, permit, batch_edges)
        }

        GraphOp::EdgeDelete {
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            src_surrogate: _,
            dst_surrogate: _,
            rls_write_check,
            ..
        } => edges::edge_delete(
            engine,
            permit,
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            rls_write_check,
        )?,

        GraphOp::ResolveEdgeDelete(_) => edges::resolve_edge_delete(),

        GraphOp::EdgeDeleteBatch { edges: batch_edges } => {
            edges::edge_delete_batch(engine, permit, batch_edges)
        }

        GraphOp::Hop {
            collection,
            start_nodes,
            edge_labels,
            direction,
            depth,
            options,
            frontier_bitmap,
            rls_filters,
            scope,
        } => traversal::hop(
            ReadTarget::new(engine, "GraphOp::Hop", collection.as_ref(), scope)?,
            start_nodes,
            traversal::HopArgs {
                edge_labels,
                direction: *direction,
                depth: *depth,
                options,
                frontier_bitmap: frontier_bitmap.as_ref(),
                rls_filters,
            },
        )?,

        GraphOp::Neighbors {
            collection,
            node_id,
            edge_labels,
            direction,
            rls_filters,
            scope,
        } => traversal::neighbors(
            ReadTarget::new(engine, "GraphOp::Neighbors", collection.as_ref(), scope)?,
            node_id,
            edge_labels,
            *direction,
            rls_filters,
        )?,

        GraphOp::NeighborsMulti {
            collection,
            node_ids,
            edge_labels,
            direction,
            max_results,
            rls_filters,
            edge_predicate,
            with_properties,
            with_weights,
            scope,
        } => {
            traversal::check_neighbors_multi_supported(edge_predicate, *with_properties)?;
            traversal::neighbors_multi(
                ReadTarget::new(
                    engine,
                    "GraphOp::NeighborsMulti",
                    collection.as_ref(),
                    scope,
                )?,
                node_ids,
                traversal::NeighborsMultiArgs {
                    edge_labels,
                    direction: *direction,
                    max_results: *max_results,
                    with_weights: *with_weights,
                    rls_filters,
                },
            )?
        }

        GraphOp::Path {
            collection,
            src,
            dst,
            edge_labels,
            max_depth,
            options,
            frontier_bitmap,
            rls_filters,
            scope,
        } => traversal::path(
            ReadTarget::new(engine, "GraphOp::Path", collection.as_ref(), scope)?,
            src,
            dst,
            traversal::PathArgs {
                edge_labels,
                max_depth: *max_depth,
                options,
                frontier_bitmap: frontier_bitmap.as_ref(),
                rls_filters,
            },
        )?,

        GraphOp::Subgraph {
            collection,
            start_nodes,
            edge_labels,
            depth,
            options,
            rls_filters,
            scope,
        } => traversal::subgraph(
            ReadTarget::new(engine, "GraphOp::Subgraph", collection.as_ref(), scope)?,
            start_nodes,
            traversal::SubgraphArgs {
                edge_labels,
                depth: *depth,
                options,
                rls_filters,
            },
        )?,

        // Lite holds its whole graph in one engine, so every stage runs over
        // it. The export and gathered stages are Origin's cross-core plans.
        GraphOp::Algo {
            algorithm,
            params,
            stage: _,
            scope,
        } => analytics::algo(engine, *algorithm, params, scope)?,

        GraphOp::SetNodeLabels { node_id, labels } => {
            analytics::set_node_labels(engine, permit, node_id, labels)
        }

        GraphOp::RemoveNodeLabels { node_id, labels } => {
            analytics::remove_node_labels(engine, permit, node_id, labels)
        }

        GraphOp::TemporalNeighbors {
            collection,
            node_id,
            edge_label,
            direction,
            scope,
            rls_filters,
        } => analytics::temporal_neighbors(
            engine,
            collection.as_str(),
            analytics::TemporalNeighborsArgs {
                node_id,
                edge_label: edge_label.as_deref(),
                direction: *direction,
                scope,
                rls_filters,
            },
        )?,

        GraphOp::Stats { collection, as_of } => {
            analytics::graph_stats(engine, collection.as_ref().map(|c| c.as_str()), *as_of)
        }

        GraphOp::RagFusion {
            collection,
            query_vector,
            vector_top_k,
            edge_label,
            direction,
            expansion_depth,
            final_top_k,
            rrf_k,
            rrf_k_triple,
            vector_field,
            options: _,
            bm25_query,
            bm25_field,
            stage,
            scope,
        } => {
            require_live(
                "GraphOp::RagFusion",
                scope,
                "its vector and text legs read current state",
            )?;
            if !matches!(stage, RagStage::Local) {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "GraphOp::RagFusion stage {stage:?} is a cross-core plan; \
                         Lite runs only RagStage::Local"
                    ),
                });
            }
            fusion_match::rag_fusion(
                engine,
                collection.as_str(),
                crate::query::graph_ops::fusion::RagFusionSpec {
                    query_vector,
                    vector_top_k: *vector_top_k,
                    edge_label: edge_label.as_deref(),
                    direction: *direction,
                    expansion_depth: *expansion_depth,
                    final_top_k: *final_top_k,
                    rrf_k: *rrf_k,
                    rrf_k_triple: *rrf_k_triple,
                    vector_field,
                    bm25_query: bm25_query.as_deref(),
                    bm25_field: bm25_field.as_deref(),
                },
            )
        }

        // Cross-shard MATCH continuation / var-len resume and the BSP
        // superstep primitives (PageRank/WCC) exist to let a distributed
        // coordinator round-trip partial state across owning shards. Lite is
        // single-node — there are no shards to resume on or stitch together
        // — so these have no local execution path.
        GraphOp::MatchContinuation { .. } => {
            Box::pin(async move { Err(unsupported::match_continuation()) })
        }

        GraphOp::MatchVarLenResume { .. } => {
            Box::pin(async move { Err(unsupported::match_var_len_resume()) })
        }

        GraphOp::NodeEdgeGuard { .. } => {
            Box::pin(async move { Err(unsupported::node_edge_guard()) })
        }

        GraphOp::NodePresenceGuard { .. } => {
            Box::pin(async move { Err(unsupported::node_presence_guard()) })
        }

        GraphOp::NodePresenceRead { .. } => {
            Box::pin(async move { Err(unsupported::node_presence_read()) })
        }

        GraphOp::TruncateEdges { .. } => {
            Box::pin(async move { Err(unsupported::truncate_edges()) })
        }

        GraphOp::BspSuperstep(_) => Box::pin(async move { Err(unsupported::bsp_superstep()) }),

        GraphOp::WccSuperstep(_) => Box::pin(async move { Err(unsupported::wcc_superstep()) }),

        // `cluster_mode` emits cross-shard frontier candidates. Lite holds
        // every node, so its MATCH output is the non-cluster output.
        GraphOp::Match {
            query,
            frontier_bitmap,
            cluster_mode: _,
            scope,
        } => {
            require_live(
                "GraphOp::Match",
                scope,
                "a WHERE predicate on a node field reads the current document",
            )?;
            fusion_match::graph_match(engine, query, frontier_bitmap.as_ref())
        }
    };

    Ok(fut)
}

#[cfg(test)]
mod tests {
    use nodedb_graph::{AlgoParams, Direction, GraphAlgorithm};
    use nodedb_physical::physical_plan::{AlgoStage, GraphReadScope, GraphSystemCut};
    use nodedb_types::value::Value;
    use nodedb_types::{DatabaseId, QualifiedCollection};

    use super::*;
    use crate::engine::graph::history::{self, EdgeValidTime};
    use crate::query::engine::test_engine;
    use crate::storage::engine::StorageEngine;

    fn at(ordinal: i64) -> GraphReadScope {
        GraphReadScope::at_installed_cut(ordinal, None)
    }

    /// Edge `a->b` lives in `[1_000, 5_000)` of bitemporal `social`.
    async fn seed<S: StorageEngine>(engine: &LiteQueryEngine<S>) {
        let storage = engine.storage.as_ref();
        history::set_bitemporal(storage, "social", true)
            .await
            .unwrap();
        let open = EdgeValidTime::resolve(None, None).unwrap();
        let key = nodedb_types::id::EdgeId::try_first(
            nodedb_types::id::NodeId::from_validated("a".into()),
            nodedb_types::id::NodeId::from_validated("b".into()),
            "E",
        )
        .unwrap()
        .to_string();
        let insert = history::edge_insert_op("social", &key, &Value::Null, 1_000, open).unwrap();
        storage.batch_write(&[insert]).await.unwrap();
        let ended = history::edge_delete_ops(storage, "social", &key, 5_000)
            .await
            .unwrap();
        storage.batch_write(&ended).await.unwrap();
    }

    async fn neighbor_count<S: StorageEngine>(engine: &LiteQueryEngine<S>, op: GraphOp) -> usize {
        dispatch(engine, &op).unwrap().await.unwrap().rows.len()
    }

    #[tokio::test]
    async fn neighbors_read_the_edges_at_the_cut() {
        let engine = test_engine().await;
        seed(&engine).await;
        let temporal = |scope| GraphOp::TemporalNeighbors {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
            node_id: "a".into(),
            edge_label: None,
            direction: Direction::Out,
            scope,
            rls_filters: Vec::new(),
        };
        assert_eq!(neighbor_count(&engine, temporal(at(2_000))).await, 1);
        assert_eq!(neighbor_count(&engine, temporal(at(6_000))).await, 0);

        let plain = |scope| GraphOp::Neighbors {
            collection: Some(QualifiedCollection::new(DatabaseId::DEFAULT, "social")),
            node_id: "a".into(),
            edge_labels: Vec::new(),
            direction: Direction::Out,
            rls_filters: Vec::new(),
            scope,
        };
        assert_eq!(neighbor_count(&engine, plain(at(2_000))).await, 1);
        assert_eq!(neighbor_count(&engine, plain(at(500))).await, 0);
    }

    #[tokio::test]
    async fn an_algorithm_runs_at_the_cut() {
        let engine = test_engine().await;
        seed(&engine).await;
        let degree = |scope| GraphOp::Algo {
            algorithm: GraphAlgorithm::Degree,
            params: AlgoParams {
                collection: "social".into(),
                ..AlgoParams::default()
            },
            stage: AlgoStage::Local,
            scope,
        };
        assert_eq!(neighbor_count(&engine, degree(at(2_000))).await, 2);
        assert_eq!(neighbor_count(&engine, degree(at(6_000))).await, 0);
    }

    #[tokio::test]
    async fn refused_cuts() {
        let engine = test_engine().await;
        seed(&engine).await;
        let neighbors = |system| GraphOp::TemporalNeighbors {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
            node_id: "a".into(),
            edge_label: None,
            direction: Direction::Out,
            scope: GraphReadScope {
                system,
                valid_at_ms: None,
                cut_marker: 0,
            },
            rls_filters: Vec::new(),
        };
        for system in [
            GraphSystemCut::TxnSnapshot(2_000),
            GraphSystemCut::AllVersions,
        ] {
            assert!(matches!(
                dispatch(&engine, &neighbors(system)),
                Err(LiteError::Unsupported { .. })
            ));
        }
        let unmarked_plain = GraphOp::Neighbors {
            collection: Some(QualifiedCollection::new(DatabaseId::DEFAULT, "plain")),
            node_id: "a".into(),
            edge_labels: Vec::new(),
            direction: Direction::Out,
            rls_filters: Vec::new(),
            scope: at(2_000),
        };
        let result = dispatch(&engine, &unmarked_plain).unwrap().await;
        assert!(matches!(result, Err(LiteError::Unsupported { .. })));
    }
}
