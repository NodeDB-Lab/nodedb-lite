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
//! The edge rows hold no node labels. The rebuild installs every label from
//! the node label source rows once the edges are in.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nodedb_mem::EngineId;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::id::EdgeId;

use crate::engine::graph::history::{self, SYSTEM_TO_CURRENT};
use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::{cow_csr_mut, publish_csr_map};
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
        // Track (collection, src, label, dst, edge_id) tuples to deduplicate across passes.
        let mut indexed: HashSet<(String, String, String, String, String)> = HashSet::new();
        let memory = self.memory_for(EngineId::Graph);
        let mut rebuilt: HashMap<String, Arc<CsrIndex>> = HashMap::new();

        {
            let crdt = self.crdt.lock_or_recover();
            let collections = crdt.collection_names();

            for crdt_coll in &collections {
                // Edge collections are named `__edges__{collection}`.
                let Some(collection) = crdt_coll.strip_prefix("__edges__") else {
                    continue;
                };
                let ids = crdt.list_ids(crdt_coll);
                if ids.is_empty() {
                    continue;
                }

                let slot = rebuilt
                    .entry(collection.to_string())
                    .or_insert_with(|| Arc::new(CsrIndex::new(memory.clone())));
                let csr = cow_csr_mut(slot, &memory)?;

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
                            let edge_id = id
                                .parse::<EdgeId>()
                                .map(|parsed| parsed.edge_id)
                                .unwrap_or_default();
                            let weight = doc
                                .fields
                                .get("weight")
                                .and_then(nodedb_graph::property_weight)
                                .unwrap_or(1.0);
                            let (src, label, dst) = edge;
                            csr.add_edge_weighted_with_id(&src, &label, &dst, &edge_id, weight)
                                .map_err(|error| {
                                    let message = format!("graph rebuild rejected edge '{crdt_coll}'/'{id}': {error}; inspect the graph data and memory limits");
                                    NodeDbError::from_wire(
                                        NodeDbError::from(crate::error::LiteError::from(error)).code(),
                                        message,
                                    )
                                })?;
                            indexed.insert((collection.to_string(), src, label, dst, edge_id));
                        }
                    }
                }
            }
        }

        // ── Pass 2: GraphHistory scan (bitemporal collections only) ───────────
        let bitemporal_collections = history::bitemporal_collections(self.storage.as_ref()).await?;

        for collection in &bitemporal_collections {
            let rows = history::collection_rows(self.storage.as_ref(), collection).await?;

            // The latest `(system_to, system_from)` of each edge. A current
            // version holds `SYSTEM_TO_CURRENT`, the largest ordinal.
            let mut edge_latest: HashMap<String, (u64, i64, Vec<u8>)> = HashMap::new();

            for row in rows {
                let Some(trailer) = row.value.last_chunk::<GRAPH_HISTORY_TRAILER_LEN>().copied()
                else {
                    continue;
                };
                let system_to = u64::from_be_bytes(trailer);
                let replace =
                    edge_latest
                        .get(&row.edge_key)
                        .is_none_or(|(prev_to, prev_from, _)| {
                            (system_to, row.system_from) > (*prev_to, *prev_from)
                        });
                if replace {
                    edge_latest.insert(row.edge_key, (system_to, row.system_from, row.value));
                }
            }

            // Add every edge whose latest version is current.
            let slot = rebuilt
                .entry(collection.to_string())
                .or_insert_with(|| Arc::new(CsrIndex::new(memory.clone())));
            let csr = cow_csr_mut(slot, &memory)?;

            for (edge_key, (system_to, _, value)) in &edge_latest {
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
                    edge_id.edge_id.clone(),
                );
                if indexed.contains(&tuple) {
                    continue;
                }
                let weight = history::decode_weight(value);
                csr.add_edge_weighted_with_id(src, label, dst, &edge_id.edge_id, weight)
                    .map_err(|error| {
                        let message = format!("graph rebuild rejected history edge '{collection}'/'{edge_key}': {error}; inspect the graph data and memory limits");
                        NodeDbError::from_wire(
                            NodeDbError::from(crate::error::LiteError::from(error)).code(),
                            message,
                        )
                    })?;
                indexed.insert(tuple);
            }
        }

        // ── Node labels from their source rows ────────────────────────────────
        let stored = crate::engine::graph::node_labels::read_all(self.storage.as_ref()).await?;
        crate::engine::graph::node_labels::install(&mut rebuilt, stored, &memory)?;
        let (old_map, old_pub, old_cols, new_cols) = {
            let mut csr_map = self.csr.lock_or_recover();
            let old_cols: Vec<String> = csr_map.keys().cloned().collect();
            let new_cols: Vec<String> = rebuilt.keys().cloned().collect();
            let old_map = std::mem::replace(&mut *csr_map, rebuilt);
            let old_pub = publish_csr_map(&self.csr_published, &csr_map);
            self.csr_state.lock_or_recover().replace_all(&csr_map);
            (old_map, old_pub, old_cols, new_cols)
        };
        drop(old_map);
        drop(old_pub);
        let mut bumped: HashSet<String> = old_cols.into_iter().collect();
        bumped.extend(new_cols);
        for name in bumped {
            self.fts_state.commits.snapshots.bump_structural(&name);
        }
        Ok(())
    }
}
