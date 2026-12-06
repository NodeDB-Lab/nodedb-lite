// SPDX-License-Identifier: Apache-2.0

//! Graph calls inside a transaction block.
//!
//! An edge write runs the shared edge unit under the block's admission, so
//! it stages into the block. A traversal walks a copy of the live CSR with
//! the block's edge writes on it, and reads each edge's properties from the
//! block's candidate when the block wrote the edge.

use std::collections::BTreeMap;

use loro::LoroValue;
use nodedb_types::document::Document;
use nodedb_types::error::NodeDbResult;
use nodedb_types::filter::EdgeFilter;
use nodedb_types::graph::Direction;
use nodedb_types::id::{EdgeId, NodeId};
use nodedb_types::protocol::EdgeWrite;
use nodedb_types::result::{SubGraph, SubGraphNode};

use crate::engine::graph::edge::edge_crdt_collection;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::graph_edges::{
    EdgeInsert, EdgeUnitHandles, check_edge_count, delete_edges, insert_edges,
};
use crate::query::txn::block::TxnBlock;
use crate::storage::engine::StorageEngine;

use super::super::graph_walk::{WalkParams, walk};
use super::scoped::BlockCall;

/// The nodes and edges of one traversal of a block.
pub(super) struct BlockTraverse<'a> {
    pub(super) collection: &'a str,
    pub(super) start: &'a NodeId,
    pub(super) depth: u8,
    pub(super) direction: Direction,
    pub(super) edge_filter: Option<&'a EdgeFilter>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// The edge unit handles of a staged call.
    fn staged_handles<'h>(&'h self, call: &'h BlockCall) -> NodeDbResult<EdgeUnitHandles<'h, S>> {
        Ok(EdgeUnitHandles {
            permit: Some(call.permit()?),
            ..self.edge_unit_handles()
        })
    }

    /// Stage the edges of `writes` into `collection`. Returns each edge's id.
    pub(super) async fn staged_insert_edges(
        &self,
        call: &BlockCall,
        statement: &str,
        collection: &str,
        writes: &[EdgeWrite],
    ) -> NodeDbResult<Vec<EdgeId>> {
        check_edge_count(statement, writes.len())?;
        let inserts: Vec<EdgeInsert<'_>> = writes
            .iter()
            .map(|edge| EdgeInsert {
                from: &edge.src,
                to: &edge.dst,
                label: edge.label.as_str(),
                edge_id: edge.edge_id.as_str(),
                properties: (!edge.properties.is_empty()).then(|| {
                    let mut doc = Document::new("");
                    for (key, value) in &edge.properties {
                        doc.set(key.clone(), value.clone());
                    }
                    doc
                }),
                valid_from_ms: edge.valid_from_ms,
                valid_until_ms: edge.valid_until_ms,
            })
            .collect();
        Ok(insert_edges(
            self.staged_handles(call)?,
            statement,
            &[(collection, inserts.as_slice())],
        )
        .await?)
    }

    /// Stage one edge insert, with `properties` as the edge's document.
    pub(super) async fn staged_insert_edge(
        &self,
        call: &BlockCall,
        collection: &str,
        edge: EdgeInsert<'_>,
    ) -> NodeDbResult<EdgeId> {
        let ids = insert_edges(
            self.staged_handles(call)?,
            "graph_insert_edge",
            &[(collection, std::slice::from_ref(&edge))],
        )
        .await?;
        ids.into_iter().next().ok_or_else(|| {
            LiteError::Corrupted {
                detail: format!("a staged edge insert into '{collection}' returned no edge id"),
            }
            .into()
        })
    }

    /// Stage the deletes of `edges` from `collection`. Returns the edges
    /// that were live in the block's view.
    pub(super) async fn staged_delete_edges(
        &self,
        call: &BlockCall,
        statement: &str,
        collection: &str,
        edges: &[EdgeId],
    ) -> NodeDbResult<u64> {
        check_edge_count(statement, edges.len())?;
        Ok(delete_edges(
            self.staged_handles(call)?,
            statement,
            &[(collection, edges)],
        )
        .await?)
    }

    /// [`NodeDbGraph::graph_traverse`](nodedb_client::NodeDbGraph::graph_traverse)
    /// inside `block`.
    pub(super) async fn staged_traverse(
        &self,
        block: &TxnBlock,
        traverse: BlockTraverse<'_>,
    ) -> NodeDbResult<SubGraph> {
        let BlockTraverse {
            collection,
            start,
            depth,
            direction,
            edge_filter,
        } = traverse;
        let memory = nodedb_mem::ScopedMemory::new(
            std::sync::Arc::clone(&self.governor),
            nodedb_types::DatabaseId::DEFAULT,
            nodedb_types::TenantId::new(0),
            nodedb_mem::EngineId::Graph,
        );
        let Some(map) = crate::query::txn::graph::overlay_map(block, &self.csr, &memory)? else {
            return self
                .graph_traverse_impl(collection, start, depth, direction, edge_filter)
                .await;
        };
        let staged_edges: BTreeMap<String, Option<LoroValue>> = block
            .state()?
            .history
            .as_ref()
            .and_then(|history| history.candidate_rows(&edge_crdt_collection(collection)))
            .unwrap_or_default();
        let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
        let csr_map = map.lock_or_recover();
        let Some(csr) = csr_map.get(collection) else {
            return Ok(SubGraph {
                nodes: Vec::new(),
                edges: Vec::new(),
            });
        };
        let result = walk(
            csr,
            &crdt,
            WalkParams {
                collection,
                start: start.as_str(),
                depth,
                direction,
                filter: edge_filter,
                destination: None,
                staged: Some(&staged_edges),
            },
        )?;
        let nodes = result
            .nodes
            .iter()
            .map(|(name, depth)| {
                Ok(SubGraphNode {
                    id: NodeId::from_validated(name.clone()),
                    depth: *depth,
                    properties: crdt
                        .read("__nodes", name)
                        .map(|row| crate::nodedb::convert::loro_row_fields(&row))
                        .transpose()?
                        .unwrap_or_default(),
                })
            })
            .collect::<Result<Vec<_>, LiteError>>()?;
        Ok(SubGraph {
            nodes,
            edges: result.edges,
        })
    }
}
