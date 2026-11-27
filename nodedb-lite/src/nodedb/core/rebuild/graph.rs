// SPDX-License-Identifier: Apache-2.0

//! Cold-start rebuild helpers for the CSR graph adjacency index.
//!
//! `rebuild_graph_indices` is called from `open_inner` when
//! `restore_csr_indices` returns an empty map, when a checkpoint the catalog
//! names did not restore, or when the stored CSR checkpoints are behind the
//! committed edge rows. It replaces every restored CSR. Two passes:
//!
//! - Pass 1 — CRDT edge scan. Every edge write, from the API or from SQL,
//!   stores its edge document in the `__edges__{collection}` CRDT collection.
//! - Pass 2 — `Namespace::GraphHistory` scan for bitemporal collections. It
//!   covers edges whose CRDT snapshot was not flushed before exit.
//!
//! The edge rows hold no node labels. The open installs the stored labels
//! on the restored CSRs, and the rebuild keeps them.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::id::EdgeId;
use nodedb_types::{DatabaseId, TenantId};

use crate::engine::graph::history::{self, SYSTEM_TO_CURRENT};
use crate::engine::graph::index::CsrIndex;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

use crate::nodedb::core::types::NodeDbLite;

/// Size of the big-endian `system_to` ordinal that ends every history value.
const GRAPH_HISTORY_TRAILER_LEN: usize = 8;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Rebuild all graph CSR adjacency indices from durable storage on cold start.
    ///
    /// See the module-level doc for the two-pass strategy.
    pub(crate) async fn rebuild_graph_indices(&self) -> NodeDbResult<()> {
        // ── Pass 1: CRDT edge scan ────────────────────────────────────────────
        // Track (collection, src, label, dst) tuples to deduplicate across passes.
        let mut indexed: HashSet<(String, String, String, String)> = HashSet::new();
        let memory = ScopedMemory::new(
            Arc::clone(&self.governor),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            EngineId::Graph,
        );

        let restored = std::mem::take(&mut *self.csr.lock_or_recover());
        let mut labels: Vec<(String, String, Vec<String>)> = Vec::new();
        for (collection, csr) in &restored {
            for (node, names) in csr.labeled_nodes() {
                let names = names.into_iter().map(str::to_owned).collect();
                labels.push((collection.clone(), node.to_owned(), names));
            }
        }
        drop(restored);

        {
            let crdt = self.crdt.lock_or_recover();
            let collections = crdt.collection_names();
            let mut csr_map = self.csr.lock_or_recover();

            for crdt_coll in &collections {
                // Edge collections are named `__edges__{collection}`.
                let Some(collection) = crdt_coll.strip_prefix("__edges__") else {
                    continue;
                };
                let ids = crdt.list_ids(crdt_coll);
                if ids.is_empty() {
                    continue;
                }

                let csr = csr_map
                    .entry(collection.to_string())
                    .or_insert_with(|| CsrIndex::new(memory.clone()));

                for id in &ids {
                    if let Some(loro_val) = crdt.read(crdt_coll, id) {
                        let doc = crate::nodedb::convert::loro_value_to_document(id, &loro_val)?;
                        let src = doc.fields.get("src").and_then(|v| match v {
                            nodedb_types::Value::String(s) => Some(s.clone()),
                            _ => None,
                        });
                        let dst = doc.fields.get("dst").and_then(|v| match v {
                            nodedb_types::Value::String(s) => Some(s.clone()),
                            _ => None,
                        });
                        let label = doc.fields.get("label").and_then(|v| match v {
                            nodedb_types::Value::String(s) => Some(s.clone()),
                            _ => None,
                        });
                        if let (Some(src), Some(dst), Some(label)) = (src, dst, label) {
                            let edge = (src, label, dst);
                            if let Err(error) = crate::nodedb::graph_edges::check_remote_edge_key(
                                crdt_coll, id, &edge,
                            ) {
                                tracing::error!(collection = %collection, row = %id, %error,
                                    "graph rebuild: skipping an edge whose endpoints disagree with its canonical key");
                                continue;
                            }
                            let (src, label, dst) = edge;
                            csr.add_edge(&src, &label, &dst).map_err(|error| {
                                let message = format!("graph rebuild rejected edge '{crdt_coll}'/'{id}': {error}; inspect the graph data and memory limits");
                                NodeDbError::from_wire(
                                    NodeDbError::from(crate::error::LiteError::from(error)).code(),
                                    message,
                                )
                            })?;
                            indexed.insert((collection.to_string(), src, label, dst));
                        }
                    }
                }
            }
        }

        // ── Pass 2: GraphHistory scan (bitemporal collections only) ───────────
        let bitemporal_collections = history::bitemporal_collections(self.storage.as_ref()).await?;

        for collection in &bitemporal_collections {
            let rows = history::collection_rows(self.storage.as_ref(), collection).await?;

            // The largest `system_to` of each edge. A current version holds
            // `SYSTEM_TO_CURRENT`, the largest ordinal.
            let mut edge_latest_system_to: HashMap<String, u64> = HashMap::new();

            for row in rows {
                let Some(trailer) = row.value.last_chunk::<GRAPH_HISTORY_TRAILER_LEN>().copied()
                else {
                    continue;
                };
                let system_to = u64::from_be_bytes(trailer);
                let entry = edge_latest_system_to.entry(row.edge_key).or_insert(0);
                if system_to > *entry {
                    *entry = system_to;
                }
            }

            // Add every edge whose latest version is current.
            let memory = self.memory_for(nodedb_mem::EngineId::Graph);
            let mut csr_map = self.csr.lock_or_recover();
            let csr = csr_map
                .entry(collection.to_string())
                .or_insert_with(|| CsrIndex::new(memory));

            for (edge_key, system_to) in &edge_latest_system_to {
                if *system_to != SYSTEM_TO_CURRENT {
                    continue;
                }
                // Every history row names its edge by the `EdgeId` display form.
                let Ok(edge_id) = edge_key.parse::<EdgeId>() else {
                    tracing::warn!(
                        collection = %collection,
                        edge_key = %edge_key.escape_debug(),
                        "graph rebuild: a GraphHistory row names no edge id; skipping it"
                    );
                    continue;
                };
                let src = edge_id.src.as_str();
                let label = &edge_id.label;
                let dst = edge_id.dst.as_str();

                let tuple = (
                    collection.to_string(),
                    src.to_string(),
                    label.to_string(),
                    dst.to_string(),
                );
                if indexed.contains(&tuple) {
                    continue;
                }
                csr.add_edge(src, label, dst).map_err(|error| {
                    let message = format!("graph rebuild rejected history edge '{collection}'/'{edge_key}': {error}; inspect the graph data and memory limits");
                    NodeDbError::from_wire(
                        NodeDbError::from(crate::error::LiteError::from(error)).code(),
                        message,
                    )
                })?;
                indexed.insert(tuple);
            }
        }

        // ── Node labels of the restored CSRs ──────────────────────────────────
        let mut csr_map = self.csr.lock_or_recover();
        for (collection, node, names) in labels {
            let csr = csr_map
                .entry(collection.clone())
                .or_insert_with(|| CsrIndex::new(memory.clone()));
            for label in names {
                csr.add_node_label(&node, &label).map_err(|error| {
                    let message = format!("graph rebuild rejected label '{label}' of node '{collection}'/'{node}': {error}; inspect the graph data and memory limits");
                    NodeDbError::from_wire(
                        NodeDbError::from(crate::error::LiteError::from(error)).code(),
                        message,
                    )
                })?;
            }
        }
        Ok(())
    }
}
