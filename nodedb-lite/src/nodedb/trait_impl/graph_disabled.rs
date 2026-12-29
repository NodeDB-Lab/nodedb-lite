// SPDX-License-Identifier: Apache-2.0

//! Disabled `NodeDbGraph` impl when the `graph` feature is compiled out.

use async_trait::async_trait;

use nodedb_client::NodeDbGraph;
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::filter::EdgeFilter;
use nodedb_types::graph::{Direction, GraphStats};
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::EdgeWrite;
use nodedb_types::result::SubGraph;

use crate::error::LiteError;
use crate::nodedb::NodeDbLite;
use crate::storage::engine::StorageEngine;

fn graph_disabled() -> NodeDbError {
    LiteError::EngineNotCompiled {
        engine: "graph",
        feature: "graph",
    }
    .into()
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl<S: StorageEngine> NodeDbGraph for NodeDbLite<S> {
    async fn graph_traverse(
        &self,
        _collection: &str,
        _start: &NodeId,
        _depth: u8,
        _direction: Direction,
        _edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<SubGraph> {
        Err(graph_disabled())
    }

    async fn graph_insert_edge(
        &self,
        _collection: &str,
        _from: &NodeId,
        _to: &NodeId,
        _edge_type: &str,
        _properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        Err(graph_disabled())
    }

    async fn graph_insert_edge_with_id(
        &self,
        _collection: &str,
        _from: &NodeId,
        _to: &NodeId,
        _edge_type: &str,
        _edge_id: &str,
        _properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        Err(graph_disabled())
    }

    async fn graph_delete_edge(&self, _collection: &str, _edge_id: &EdgeId) -> NodeDbResult<()> {
        Err(graph_disabled())
    }

    async fn graph_stats(
        &self,
        _collection: Option<&str>,
        _as_of: Option<i64>,
    ) -> NodeDbResult<Vec<GraphStats>> {
        Err(graph_disabled())
    }

    async fn graph_pagerank(
        &self,
        _collection: &str,
        _personalization: Option<std::collections::HashMap<String, f64>>,
        _damping: Option<f64>,
        _max_iterations: Option<u32>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        Err(graph_disabled())
    }

    async fn graph_shortest_path(
        &self,
        _collection: &str,
        _from: &NodeId,
        _to: &NodeId,
        _max_depth: u8,
        _edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<Option<Vec<NodeId>>> {
        Err(graph_disabled())
    }

    async fn graph_insert_edges(
        &self,
        _collection: &str,
        _edges: &[EdgeWrite],
    ) -> NodeDbResult<u64> {
        Err(graph_disabled())
    }

    async fn graph_delete_edges(&self, _collection: &str, _edges: &[EdgeId]) -> NodeDbResult<u64> {
        Err(graph_disabled())
    }

    async fn batch_graph_insert_edges(
        &self,
        _collection: &str,
        _edges: &[(&str, &str, &str)],
    ) -> NodeDbResult<()> {
        Err(graph_disabled())
    }
}
