// SPDX-License-Identifier: Apache-2.0
//! Algorithm, label, temporal, and stats `GraphOp` arms.

use std::sync::Arc;

use nodedb_graph::{AlgoParams, Direction, GraphAlgorithm};
use nodedb_physical::physical_plan::{GraphReadScope, GraphSystemCut};
use nodedb_types::RlsWriteCheck;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::graph_ops::{algorithms, labels, stats, temporal, traversal};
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
        if cut.is_none()
            && let Some(block) = crate::query::txn::scope::scoped_block()
            && let Some(overlay) = crate::query::txn::graph::overlay_map(&block, &live, &memory)?
        {
            let csr = overlay
                .lock()
                .map_err(|_| LiteError::LockPoisoned)?
                .get(&params.collection)
                .cloned();
            return algorithms::run_algo_on(csr.as_deref(), algorithm, &params);
        }
        temporal::algorithm_at(&storage, &live, &memory, algorithm, &params, cut).await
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
        let change = crate::query::txn::graph::StagedLabels {
            collection: collection.clone(),
            node: node_id.clone(),
            labels: labels.clone(),
            set: true,
        };
        if stage_labels(engine, permit, change).await? {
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

/// Stage a node label change in the block of this task under `permit`, the
/// block's mutation admission. Returns `false` outside a block, so the
/// change commits at once.
///
/// The change begins the block's write, so the block's COMMIT writes its
/// label source rows even when the block holds no other write.
async fn stage_labels<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    change: crate::query::txn::graph::StagedLabels,
) -> Result<bool, LiteError> {
    let Some(block) = crate::query::txn::scope::scoped_block() else {
        return Ok(false);
    };
    let permit = permit.ok_or_else(|| LiteError::BadRequest {
        detail: "a staged node label write requires the block's mutation admission".into(),
    })?;
    let mut state = block.state()?;
    state.begin_write(engine, permit).await?;
    state.graph.record_labels(change);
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
        let change = crate::query::txn::graph::StagedLabels {
            collection: collection.clone(),
            node: node_id.clone(),
            labels: labels.clone(),
            set: false,
        };
        if stage_labels(engine, permit, change).await? {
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
        if cut.is_none()
            && let Some(block) = crate::query::txn::scope::scoped_block()
            && let Some(overlay) = crate::query::txn::graph::overlay_map(&block, &live, &memory)?
        {
            let csr = overlay
                .lock()
                .map_err(|_| LiteError::LockPoisoned)?
                .get(collection.as_str())
                .cloned();
            return traversal::neighbors_on(
                csr.as_deref(),
                &node_id,
                edge_label.as_deref().as_slice(),
                direction,
            );
        }
        temporal::temporal_neighbors(
            &storage,
            &live,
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
        if as_of.is_none()
            && let Some(block) = crate::query::txn::scope::scoped_block()
            && let Some(overlay) = crate::query::txn::graph::overlay_map(&block, &csr_map, &memory)?
        {
            let map = overlay.lock().map_err(|_| LiteError::LockPoisoned)?;
            return stats::graph_stats_in_map(&map, collection.as_deref());
        }
        stats::graph_stats(&storage, &csr_map, &memory, collection.as_deref(), as_of).await
    })
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use std::sync::Arc;

    use nodedb_client::NodeDbGraph;
    use nodedb_physical::physical_plan::GraphOp;
    use nodedb_types::id::NodeId;

    use super::super::dispatch::dispatch_admitted;
    use crate::nodedb::LockExt;
    use crate::query::txn::stage::TxnStage;
    use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

    async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
        let config = LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        };
        NodeDbLite::open_at_path_with_config(path, Encryption::Plaintext, config)
            .await
            .unwrap()
    }

    fn labels_of(db: &NodeDbLite<PagedbStorageDefault>, name: &str) -> Vec<String> {
        let map = db.csr.lock_or_recover();
        let Some(csr) = map.get("g") else {
            return Vec::new();
        };
        let Some(id) = csr.node_id_raw(name) else {
            return Vec::new();
        };
        csr.node_labels(id).into_iter().map(str::to_owned).collect()
    }

    /// Stage `SetNodeLabels` of `label` on `node` in a new block of `db`.
    async fn staged_block(
        db: &NodeDbLite<PagedbStorageDefault>,
        node: &str,
        label: &str,
    ) -> TxnStage {
        let engine = &db.query_engine;
        let mut stage = TxnStage::begin(engine);
        let permit = stage.admit(engine).await.unwrap().clone();
        let op = GraphOp::SetNodeLabels {
            node_id: node.into(),
            labels: vec![label.into()],
        };
        crate::query::txn::scope::scope(stage.block_arc(), async {
            dispatch_admitted(engine, Some(&permit), &op).unwrap().await
        })
        .await
        .unwrap();
        stage
    }

    /// A block's label change commits in the block's batch, and the live
    /// CSR takes it only then. A block that does not commit leaves no
    /// label, live or after a reopen.
    #[tokio::test]
    async fn block_labels_survive_a_reopen_only_after_commit() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("block.db");
        {
            let db = open(&path).await;
            let (a, b) = (
                NodeId::from_validated("a".to_owned()),
                NodeId::from_validated("b".to_owned()),
            );
            db.graph_insert_edge("g", &a, &b, "E", None).await.unwrap();
            db.flush().await.unwrap();

            let rolled_back = staged_block(&db, "a", "Draft").await;
            rolled_back.rollback().unwrap();
            assert!(labels_of(&db, "a").is_empty());

            let committed = staged_block(&db, "b", "Person").await;
            assert!(
                labels_of(&db, "b").is_empty(),
                "the live CSR takes no label before COMMIT"
            );
            committed.commit(&db.query_engine).await.unwrap();
            assert_eq!(labels_of(&db, "b"), vec!["Person".to_string()]);

            let abandoned = staged_block(&db, "a", "Pending").await;
            drop(abandoned);
            db.shutdown().await;
        }

        let db = open(&path).await;
        assert!(labels_of(&db, "a").is_empty());
        assert_eq!(labels_of(&db, "b"), vec!["Person".to_string()]);
    }
}
