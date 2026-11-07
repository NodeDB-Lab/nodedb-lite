// SPDX-License-Identifier: Apache-2.0

//! The single `impl NodeDbGraph for NodeDbLite<S>` block.
//!
//! Each method delegates to an inherent helper in `graph`, `graph_traversal`,
//! or `batch`.

use async_trait::async_trait;

use nodedb_client::NodeDbGraph;
use nodedb_types::document::Document;
use nodedb_types::error::NodeDbResult;
use nodedb_types::filter::EdgeFilter;
use nodedb_types::graph::{Direction, GraphStats};
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::{EdgeWrite, edge_batch_over_cap};
use nodedb_types::result::SubGraph;

use crate::engine::graph::edge::edge_crdt_collection;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::storage::engine::StorageEngine;

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl<S: StorageEngine> NodeDbGraph for NodeDbLite<S> {
    async fn graph_traverse(
        &self,
        collection: &str,
        start: &NodeId,
        depth: u8,
        direction: Direction,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<SubGraph> {
        self.graph_traverse_impl(collection, start, depth, direction, edge_filter)
            .await
    }

    async fn graph_insert_edge(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        self.graph_insert_edge_impl(collection, from, to, edge_type, properties)
            .await
    }

    async fn graph_delete_edge(&self, collection: &str, edge_id: &EdgeId) -> NodeDbResult<()> {
        self.graph_delete_edge_impl(collection, edge_id).await
    }

    async fn graph_stats(
        &self,
        collection: Option<&str>,
        as_of: Option<i64>,
    ) -> NodeDbResult<Vec<GraphStats>> {
        self.graph_stats_impl(collection, as_of).await
    }

    async fn graph_pagerank(
        &self,
        collection: &str,
        personalization: Option<std::collections::HashMap<String, f64>>,
        damping: Option<f64>,
        max_iterations: Option<u32>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        self.graph_pagerank_impl(collection, personalization, damping, max_iterations)
            .await
    }

    async fn graph_shortest_path(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        max_depth: u8,
        edge_filter: Option<&EdgeFilter>,
    ) -> NodeDbResult<Option<Vec<NodeId>>> {
        self.graph_shortest_path_impl(collection, from, to, max_depth, edge_filter)
            .await
    }

    /// Writes every edge through the batched CSR-lock-once, single-CRDT-write
    /// path. A call over the edge cap, or an edge with a valid time, is refused
    /// before any edge lands.
    async fn graph_insert_edges(&self, collection: &str, edges: &[EdgeWrite]) -> NodeDbResult<u64> {
        if let Some(detail) = edge_batch_over_cap("graph_insert_edges", edges.len()) {
            return Err(LiteError::BadRequest { detail }.into());
        }
        if edges
            .iter()
            .any(|e| e.valid_from_ms.is_some() || e.valid_until_ms.is_some())
        {
            return Err(LiteError::Unsupported {
                detail: "graph_insert_edges: edge valid time is not supported on Lite".into(),
            }
            .into());
        }
        let owned: Vec<(NodeId, NodeId, &str, Option<Document>)> = edges
            .iter()
            .map(|e| {
                let properties = (!e.properties.is_empty()).then(|| {
                    let mut doc = Document::new("");
                    for (key, value) in &e.properties {
                        doc.set(key.clone(), value.clone());
                    }
                    doc
                });
                (e.src.clone(), e.dst.clone(), e.label.as_str(), properties)
            })
            .collect();
        let written = self.batch_graph_insert_edges(collection, &owned).await?;
        Ok(written.len() as u64)
    }

    /// Deletes each edge through the single-edge path and counts the edges
    /// that were live. A call over the edge cap is refused before any edge is
    /// deleted.
    async fn graph_delete_edges(&self, collection: &str, edges: &[EdgeId]) -> NodeDbResult<u64> {
        if let Some(detail) = edge_batch_over_cap("graph_delete_edges", edges.len()) {
            return Err(LiteError::BadRequest { detail }.into());
        }
        let edge_coll = edge_crdt_collection(collection);
        let mut deleted = 0u64;
        for edge_id in edges {
            let live = {
                let crdt = self.crdt.lock_or_recover();
                crdt.exists(&edge_coll, &format!("{edge_id}"))
            };
            self.graph_delete_edge_impl(collection, edge_id).await?;
            if live {
                deleted += 1;
            }
        }
        Ok(deleted)
    }

    /// Overrides the trait's default (which chunks through `graph_insert_edges`)
    /// with the batched CSR-lock-once, single-CRDT-write path. Every edge is
    /// inserted with no properties.
    async fn batch_graph_insert_edges(
        &self,
        collection: &str,
        edges: &[(&str, &str, &str)],
    ) -> NodeDbResult<()> {
        let owned: Vec<(NodeId, NodeId, &str, Option<Document>)> = edges
            .iter()
            .map(|&(src, dst, label)| {
                (
                    NodeId::from_validated(src.to_string()),
                    NodeId::from_validated(dst.to_string()),
                    label,
                    None,
                )
            })
            .collect();
        self.batch_graph_insert_edges(collection, &owned).await?;
        Ok(())
    }
}
