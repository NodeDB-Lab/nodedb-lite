// SPDX-License-Identifier: Apache-2.0

//! The edge delete unit behind `graph_delete_edge` and
//! `graph_delete_edges`.
//!
//! The unit runs in the order the insert unit does: check, read and encode
//! the history writes, apply the CSR pass and the CRDT unit in memory, then
//! write the history in one atomic storage batch. A failure at any step
//! reverts the steps before it, so no edge is removed.
//!
//! The unit holds the collection's edge write gate from its history read
//! to its commit or revert, as the insert unit does.

use std::collections::HashSet;

use nodedb_types::error::NodeDbResult;
use nodedb_types::id::EdgeId;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::graph::csr_unit::{CsrPass, apply_csr_pass};
use crate::engine::graph::edge::{edge_crdt_collection, edge_id_for};
use crate::engine::graph::history;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::check::check_edge;
use super::revert::MemorySteps;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Delete `edges` from `collection` as one unit. Returns the edges that
    /// were live and are now deleted.
    ///
    /// An edge is named by its endpoints and label: the `seq` of each id is
    /// ignored. An edge named twice counts once.
    pub(crate) async fn delete_edge_unit(
        &self,
        statement: &str,
        collection: &str,
        edges: &[EdgeId],
    ) -> NodeDbResult<u64> {
        let mut seen: HashSet<String> = HashSet::with_capacity(edges.len());
        let mut targets: Vec<(&EdgeId, String)> = Vec::with_capacity(edges.len());
        for edge in edges {
            check_edge(statement, &edge.src, &edge.dst, &edge.label)?;
            let key = format!("{}", edge_id_for(&edge.src, &edge.dst, &edge.label)?);
            if seen.insert(key.clone()) {
                targets.push((edge, key));
            }
        }
        if targets.is_empty() {
            return Ok(0);
        }

        // Held to the unit's commit or revert, and dropped after `steps`.
        let _gate = self.edge_write_gates.lock(collection).await;
        let bitemporal = history::is_bitemporal(self.storage.as_ref(), collection).await?;
        let mut history_ops = Vec::new();
        if bitemporal {
            let system_to = next_system_ordinal();
            for (_, key) in &targets {
                history_ops.extend(
                    history::edge_delete_ops(self.storage.as_ref(), collection, key, system_to)
                        .await?,
                );
            }
        }

        let csr_edges: Vec<(&str, &str, &str)> = targets
            .iter()
            .map(|(e, _)| (e.src.as_str(), e.label.as_str(), e.dst.as_str()))
            .collect();
        let csr_changes = match self.csr.lock_or_recover().get_mut(collection) {
            Some(csr) => apply_csr_pass(csr, &csr_edges, CsrPass::Remove)?,
            None => Vec::new(),
        };
        let mut steps = MemorySteps::new(self, collection, csr_changes);

        let edge_coll = edge_crdt_collection(collection);
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = targets
            .iter()
            .map(|(_, key)| (key.as_str(), CrdtUnitWrite::Delete))
            .collect();
        // The live count and the unit share one lock, so no write lands
        // between them.
        let applied = {
            let mut crdt = self.crdt.lock_or_recover();
            let live = targets
                .iter()
                .filter(|(_, key)| crdt.exists(&edge_coll, key))
                .count() as u64;
            crdt.apply_unit(&edge_coll, &rows).map(|unit| (unit, live))
        };
        let live = match applied {
            Ok((unit, live)) => {
                steps.set_unit(unit);
                live
            }
            Err(error) => return Err(steps.revert(error).into()),
        };

        if !history_ops.is_empty()
            && let Err(error) = self.storage.batch_write(&history_ops).await
        {
            return Err(steps.revert(error).into());
        }
        steps.commit();

        self.update_memory_stats();
        Ok(live)
    }
}
