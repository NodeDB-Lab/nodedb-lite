// SPDX-License-Identifier: Apache-2.0
//! Algorithm, label, temporal, and stats `GraphOp` arms.

use std::sync::Arc;

use nodedb_graph::{AlgoParams, Direction, GraphAlgorithm};
use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};
use nodedb_types::RlsWriteCheck;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::graph_ops::{labels, stats, temporal};
use crate::storage::engine::StorageEngine;

use super::super::graph_resolve::resolve_collection_for_nodes;
use super::super::policy::deny_policy;
use super::dispatch::GraphFut;
use super::scope::{graph_memory, read_cut};

/// Run `algorithm` over `params.collection` at `scope`.
pub(super) fn algo<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    algorithm: GraphAlgorithm,
    params: &AlgoParams,
    scope: &GraphReadScope,
) -> Result<GraphFut<'a>, LiteError> {
    let cut = read_cut("GraphOp::Algo", scope)?;
    let storage = Arc::clone(&engine.storage);
    let live = Arc::clone(&engine.csr);
    let memory = graph_memory(engine);
    let params = params.clone();
    Ok(Box::pin(async move {
        // A live run inside a block sees the block's own edge writes.
        let csr_map = match cut {
            None => crate::query::txn::graph::live_view(&live, &memory)?,
            Some(_) => live,
        };
        temporal::algorithm_at(&storage, &csr_map, &memory, algorithm, &params, cut).await
    }))
}

/// Handle `GraphOp::SetNodeLabels` under `permit`, the caller's source
/// admission when it holds one.
pub(super) fn set_node_labels<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    node_id: &str,
    labels: &[String],
) -> GraphFut<'a> {
    let csr_map = engine.csr.clone();
    let memory = graph_memory(engine);
    let node_id = node_id.to_owned();
    let labels = labels.to_vec();
    Box::pin(async move {
        // SetNodeLabels carries no collection field; resolve via node presence.
        let view = crate::query::txn::graph::live_view(&csr_map, &memory)?;
        let collection = resolve_collection_for_nodes(&view, std::slice::from_ref(&node_id));
        if stage_labels(&collection, &node_id, &labels, true)? {
            return Ok(labels_result(&labels));
        }
        let target = labels::NodeLabels {
            collection: &collection,
            node_id: &node_id,
            labels: &labels,
        };
        labels::set_node_labels(engine, permit, target).await
    })
}

/// Stage a node label change in the block of this task. Returns `false`
/// outside a block, so the change applies at once.
fn stage_labels(
    collection: &str,
    node_id: &str,
    labels: &[String],
    set: bool,
) -> Result<bool, LiteError> {
    let Some(block) = crate::query::txn::scope::scoped_block() else {
        return Ok(false);
    };
    block
        .state()?
        .graph
        .record_labels(crate::query::txn::graph::StagedLabels {
            collection: collection.to_owned(),
            node: node_id.to_owned(),
            labels: labels.to_vec(),
            set,
        });
    Ok(true)
}

/// The result a node label change reports, as the live change reports it.
fn labels_result(labels: &[String]) -> nodedb_types::result::QueryResult {
    nodedb_types::result::QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: labels.len() as u64,
        command: Some("UPDATE".into()),
    }
}

/// Handle `GraphOp::RemoveNodeLabels` under `permit`, the caller's source
/// admission when it holds one.
pub(super) fn remove_node_labels<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    node_id: &str,
    labels: &[String],
) -> GraphFut<'a> {
    let csr_map = engine.csr.clone();
    let memory = graph_memory(engine);
    let node_id = node_id.to_owned();
    let labels = labels.to_vec();
    Box::pin(async move {
        let view = crate::query::txn::graph::live_view(&csr_map, &memory)?;
        let collection = resolve_collection_for_nodes(&view, std::slice::from_ref(&node_id));
        if stage_labels(&collection, &node_id, &labels, false)? {
            return Ok(labels_result(&labels));
        }
        let target = labels::NodeLabels {
            collection: &collection,
            node_id: &node_id,
            labels: &labels,
        };
        labels::remove_node_labels(engine, permit, target).await
    })
}

/// Grouped tail fields of `GraphOp::TemporalNeighbors`, kept out of the
/// function signature so it stays under clippy's argument-count lint.
pub(super) struct TemporalNeighborsArgs<'a> {
    pub node_id: &'a str,
    pub edge_label: Option<&'a str>,
    pub direction: Direction,
    pub scope: &'a GraphReadScope,
    pub rls_filters: &'a [u8],
}

pub(super) fn temporal_neighbors<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &str,
    args: TemporalNeighborsArgs<'_>,
) -> Result<GraphFut<'a>, LiteError> {
    deny_policy(
        "GraphOp::TemporalNeighbors",
        None,
        &[args.rls_filters],
        &RlsWriteCheck::NoPolicyApplies,
    )?;
    // The answer holds one row per base edge, so every system-time version
    // of an edge has no row to land in. Origin answers it `Unsupported`.
    if matches!(args.scope.system, GraphSystemCut::AllVersions) {
        return Err(LiteError::Unsupported {
            detail: "AS OF SYSTEM TIME NULL (all-versions) is not supported on graph neighbors"
                .into(),
        });
    }
    let cut = read_cut("GraphOp::TemporalNeighbors", args.scope)?;
    let storage = Arc::clone(&engine.storage);
    let live = Arc::clone(&engine.csr);
    let memory = graph_memory(engine);
    let collection = collection.to_owned();
    let node_id = args.node_id.to_owned();
    let edge_label = args.edge_label.map(str::to_owned);
    let direction = args.direction;
    Ok(Box::pin(async move {
        // A live read inside a block sees the block's own edge writes.
        let csr_map = match cut {
            None => crate::query::txn::graph::live_view(&live, &memory)?,
            Some(_) => live,
        };
        temporal::temporal_neighbors(
            &storage,
            &csr_map,
            &memory,
            temporal::TemporalNeighborsParams {
                collection: collection.as_str(),
                node_id: &node_id,
                edge_label: edge_label.as_deref(),
                direction,
                cut,
            },
        )
        .await
    }))
}

pub(super) fn graph_stats<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: Option<&str>,
    as_of: Option<i64>,
) -> GraphFut<'a> {
    let storage = engine.storage.clone();
    let csr_map = engine.csr.clone();
    let memory = graph_memory(engine);
    let collection = collection.map(str::to_owned);
    Box::pin(async move {
        // A live count inside a block sees the block's own edge writes.
        let csr_map = match as_of {
            None => crate::query::txn::graph::live_view(&csr_map, &memory)?,
            Some(_) => csr_map,
        };
        stats::graph_stats(&storage, &csr_map, &memory, collection.as_deref(), as_of).await
    })
}
