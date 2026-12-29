// SPDX-License-Identifier: Apache-2.0

//! Graph engine helpers for `NodeDbLite`.

use std::collections::{HashMap, HashSet};

#[cfg(feature = "sql")]
use nodedb_graph::params::{AlgoParams, GraphAlgorithm};
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::graph::GraphStats;
use nodedb_types::id::{EdgeId, NodeId};
#[cfg(feature = "sql")]
use nodedb_types::value::Value;

use crate::engine::graph::edge::{edge_crdt_collection, edge_id_with_id};
use crate::engine::graph::published::csr_view_for_collection;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::loro_value_to_document;
use crate::nodedb::graph_edges::EdgeInsert;
#[cfg(feature = "sql")]
use crate::query::graph_ops::algorithms;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Insert one edge through the edge insert unit: the collection-scoped
    /// CSR index, a CRDT row holding `src`, `dst`, `label` and the
    /// properties, and edge history on a bitemporal collection.
    pub(super) async fn graph_insert_edge_impl(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        self.graph_insert_edge_with_id_impl(collection, from, to, edge_type, "", properties)
            .await
    }

    /// Insert one parallel edge with explicit `edge_id` through the edge
    /// insert unit.
    pub(super) async fn graph_insert_edge_with_id_impl(
        &self,
        collection: &str,
        from: &NodeId,
        to: &NodeId,
        edge_type: &str,
        edge_id: &str,
        properties: Option<Document>,
    ) -> NodeDbResult<EdgeId> {
        let id = edge_id_with_id(from, to, edge_type, edge_id)?;
        let edge = EdgeInsert {
            from,
            to,
            label: edge_type,
            edge_id,
            properties,
            valid_from_ms: None,
            valid_until_ms: None,
        };
        #[cfg(feature = "sql")]
        {
            self.insert_edge_unit("graph_insert_edge", collection, &[edge])
                .await?;
            Ok(id)
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (id, edge);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Delete one edge through the edge delete unit. An edge that is not
    /// live deletes nothing.
    pub(super) async fn graph_delete_edge_impl(
        &self,
        collection: &str,
        edge_id: &EdgeId,
    ) -> NodeDbResult<()> {
        #[cfg(feature = "sql")]
        {
            self.delete_edge_unit(
                "graph_delete_edge",
                collection,
                std::slice::from_ref(edge_id),
            )
            .await?;
            Ok(())
        }
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, edge_id);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Return edge statistics for `collection`. When `collection` is `Some(name)`,
    /// counts reflect only the edges in that collection. When `collection` is `None`,
    /// all known graph collections are aggregated and a single combined entry is
    /// returned under the key `"*"`.
    ///
    /// `as_of` is not supported on Lite: the backend has no bitemporal store.
    /// Passing `Some(_)` returns an error.
    pub(super) async fn graph_stats_impl(
        &self,
        collection: Option<&str>,
        as_of: Option<i64>,
    ) -> NodeDbResult<Vec<GraphStats>> {
        if as_of.is_some() {
            return Err(NodeDbError::from(crate::error::LiteError::Unsupported {
                detail: "AS OF SYSTEM TIME is not supported on the Lite backend".into(),
            }));
        }

        let crdt = match collection {
            Some(name) => crate::engine::crdt::crdt_view_for_collection(&self.crdt, name)?,
            None => crate::engine::crdt::crdt_view(&self.crdt)?,
        };

        // Determine which CRDT collections to aggregate.
        let edge_colls: Vec<String> = match collection {
            Some(name) => vec![edge_crdt_collection(name)],
            None => crdt
                .collection_names()
                .into_iter()
                .filter(|c| c.starts_with("__edges__"))
                .collect(),
        };

        let mut node_ids: HashSet<String> = HashSet::new();
        let mut label_counts: HashMap<String, u64> = HashMap::new();
        let mut total_edges: u64 = 0;

        for ec in &edge_colls {
            let edge_ids = crdt.list_ids(ec);
            total_edges += edge_ids.len() as u64;
            for key in &edge_ids {
                if let Some(loro_val) = crdt.read(ec, key) {
                    let doc = loro_value_to_document(key, &loro_val)?;
                    if let Some(label) = doc.get_str("label") {
                        *label_counts.entry(label.to_string()).or_insert(0) += 1;
                    }
                    if let Some(src) = doc.get_str("src") {
                        node_ids.insert(src.to_string());
                    }
                    if let Some(dst) = doc.get_str("dst") {
                        node_ids.insert(dst.to_string());
                    }
                }
            }
        }

        let mut labels: Vec<(String, u64)> = label_counts.into_iter().collect();
        labels.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));

        let coll_name = collection.unwrap_or("*").to_string();
        Ok(vec![GraphStats {
            collection: coll_name,
            node_count: node_ids.len() as u64,
            edge_count: total_edges,
            distinct_label_count: labels.len() as u64,
            labels,
        }])
    }

    /// Run PageRank (or Personalized PageRank) on the collection's CSR graph.
    ///
    /// Returns an empty `Vec` when the collection has no edges rather than an
    /// error — an empty graph simply has no ranks to report.
    pub(super) async fn graph_pagerank_impl(
        &self,
        collection: &str,
        personalization: Option<std::collections::HashMap<String, f64>>,
        damping: Option<f64>,
        max_iterations: Option<u32>,
    ) -> NodeDbResult<Vec<(String, f64)>> {
        #[cfg(not(feature = "sql"))]
        {
            let _ = (collection, damping, max_iterations, personalization);
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
        #[cfg(feature = "sql")]
        {
            // Fast path: if the collection isn't in the CSR view it has no edges.
            let Some(csr) = csr_view_for_collection(&self.csr, collection)? else {
                return Ok(Vec::new());
            };

            let params = AlgoParams {
                collection: collection.to_string(),
                damping,
                max_iterations: max_iterations.map(|v| v as usize),
                personalization_vector: personalization,
                ..Default::default()
            };

            let result =
                algorithms::run_algo_on(Some(csr.as_ref()), GraphAlgorithm::PageRank, &params)?;

            // `result.columns` == ["node_id", "rank"]; extract and sort descending.
            let mut pairs: Vec<(String, f64)> = result
                .rows
                .into_iter()
                .filter_map(|mut row| {
                    if row.len() < 2 {
                        return None;
                    }
                    let rank = match row.pop() {
                        Some(Value::Float(f)) => f,
                        _ => return None,
                    };
                    let node_id = match row.pop() {
                        Some(Value::String(s)) => s,
                        _ => return None,
                    };
                    Some((node_id, rank))
                })
                .collect();

            pairs.sort_unstable_by(|(_, a), (_, b)| {
                b.partial_cmp(a).unwrap_or(std::cmp::Ordering::Equal)
            });
            Ok(pairs)
        }
    }
}
