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
use nodedb_types::protocol::EdgeWrite;
use nodedb_types::result::SubGraph;

use crate::nodedb::NodeDbLite;
use crate::nodedb::graph_edges::{EdgeInsert, check_edge_count};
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
        self.fts_state.commits.check_readable()?;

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

    async fn graph_insert_edge_with_id(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        edge_id: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        self.graph_insert_edge_with_id_impl(collection, from, to, edge_type, edge_id, properties)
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
        self.fts_state.commits.check_readable()?;

        self.graph_stats_impl(collection, as_of).await
    }

    async fn graph_pagerank(
        &self,
        collection: &str,
        personalization: Option<std::collections::HashMap<String, f64>>,
        damping: Option<f64>,
        max_iterations: Option<u32>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        self.fts_state.commits.check_readable()?;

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
        self.fts_state.commits.check_readable()?;

        self.graph_shortest_path_impl(collection, from, to, max_depth, edge_filter)
            .await
    }

    /// Writes every edge, with its properties and valid time, through the
    /// edge insert unit. A call over the edge cap is refused before any edge
    /// is read or written.
    async fn graph_insert_edges(&self, collection: &str, edges: &[EdgeWrite]) -> NodeDbResult<u64> {
        check_edge_count("graph_insert_edges", edges.len())?;
        let inserts: Vec<EdgeInsert<'_>> = edges
            .iter()
            .map(|e| EdgeInsert {
                from: &e.src,
                to: &e.dst,
                label: e.label.as_str(),
                edge_id: e.edge_id.as_str(),
                properties: (!e.properties.is_empty()).then(|| {
                    let mut doc = Document::new("");
                    for (key, value) in &e.properties {
                        doc.set(key.clone(), value.clone());
                    }
                    doc
                }),
                valid_from_ms: e.valid_from_ms,
                valid_until_ms: e.valid_until_ms,
            })
            .collect();
        #[cfg(feature = "sql")]
        {
            let written = self
                .insert_edge_unit("graph_insert_edges", collection, &inserts)
                .await?;
            Ok(written.len() as u64)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = inserts;
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Deletes every edge through the edge delete unit and counts the edges
    /// that were live. A call over the edge cap is refused before any edge is
    /// read or deleted.
    async fn graph_delete_edges(&self, collection: &str, edges: &[EdgeId]) -> NodeDbResult<u64> {
        check_edge_count("graph_delete_edges", edges.len())?;
        #[cfg(feature = "sql")]
        {
            self.delete_edge_unit("graph_delete_edges", collection, edges)
                .await
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, edges);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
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
