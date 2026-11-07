// SPDX-License-Identifier: Apache-2.0

//! The edge insert unit behind `graph_insert_edge`, `graph_insert_edges`
//! and `batch_graph_insert_edges`.
//!
//! The unit runs in this order:
//!
//! 1. Check every edge, and resolve its valid time. A refusal writes
//!    nothing.
//! 2. Read the collection's bitemporal flag and encode every history row.
//! 3. Apply the CSR pass, then the CRDT unit. Both live in memory, and
//!    each step reverts the steps before it when it fails.
//! 4. Write every history row in one atomic storage batch. A failed
//!    batch reverts the CRDT unit and the CSR pass.
//!
//! Every step holds the collection's edge write gate, so no other edge
//! unit on the collection runs between a step and its revert.
//!
//! The only durable write comes last and is atomic. So a failure at any
//! step leaves no edge written, and its undo never needs a second durable
//! write.

use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::id::{EdgeId, NodeId};

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::graph::csr_unit::{CsrPass, apply_csr_pass};
use crate::engine::graph::edge::{
    edge_crdt_collection, edge_crdt_fields, edge_history_value, edge_id_for,
};
use crate::engine::graph::history::{self, EdgeValidTime};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::check::check_edge;
use super::revert::MemorySteps;

/// One edge of an insert unit.
pub(crate) struct EdgeInsert<'a> {
    pub from: &'a NodeId,
    pub to: &'a NodeId,
    pub label: &'a str,
    pub properties: Option<Document>,
    /// Start of the valid time. `None` takes the write's time.
    pub valid_from_ms: Option<i64>,
    /// Exclusive end of the valid time. `None` leaves it open.
    pub valid_until_ms: Option<i64>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Insert `edges` into `collection` as one unit. Returns each edge's id,
    /// in input order.
    ///
    /// A named valid time needs a bitemporal collection: Lite keeps valid
    /// time only in edge history, which a plain collection does not write.
    pub(crate) async fn insert_edge_unit(
        &self,
        statement: &str,
        collection: &str,
        edges: &[EdgeInsert<'_>],
    ) -> NodeDbResult<Vec<EdgeId>> {
        if edges.is_empty() {
            return Ok(Vec::new());
        }
        if self.governor.worst_engine_pressure() == nodedb_mem::PressureLevel::Emergency {
            return Err(NodeDbError::storage(LiteError::Backpressure {
                detail: format!("{statement} rejected: memory governor is at Emergency pressure"),
            }));
        }

        // Held to the unit's commit or revert, and dropped after `steps`.
        // The ordinal comes after it, so units on one collection take
        // their ordinals in commit order.
        let _gate = self.edge_write_gates.lock(collection).await;
        let system_from = next_system_ordinal();
        let mut edge_ids: Vec<EdgeId> = Vec::with_capacity(edges.len());
        let mut valid_times: Vec<EdgeValidTime> = Vec::with_capacity(edges.len());
        for edge in edges {
            check_edge(statement, edge.from, edge.to, edge.label)?;
            edge_ids.push(edge_id_for(edge.from, edge.to, edge.label)?);
            valid_times.push(EdgeValidTime::resolve(
                edge.valid_from_ms,
                edge.valid_until_ms,
                system_from,
            )?);
        }

        let bitemporal = history::is_bitemporal(self.storage.as_ref(), collection).await?;
        let edge_keys: Vec<String> = edge_ids.iter().map(|id| format!("{id}")).collect();
        let history_ops = if bitemporal {
            edges
                .iter()
                .zip(&edge_keys)
                .zip(&valid_times)
                .map(|((edge, key), valid)| {
                    let props =
                        edge_history_value(edge.from, edge.to, edge.label, &edge.properties);
                    history::edge_insert_op(collection, key, &props, system_from, *valid)
                })
                .collect::<Result<Vec<_>, LiteError>>()?
        } else {
            refuse_valid_time_without_history(statement, collection, edges)?;
            Vec::new()
        };

        let csr_edges: Vec<(&str, &str, &str)> = edges
            .iter()
            .map(|e| (e.from.as_str(), e.label, e.to.as_str()))
            .collect();
        let csr_changes = {
            let memory = self.memory_for(nodedb_mem::EngineId::Graph);
            let mut csr_map = self.csr.lock_or_recover();
            let csr = csr_map
                .entry(collection.to_string())
                .or_insert_with(|| CsrIndex::new(memory));
            apply_csr_pass(csr, &csr_edges, CsrPass::Add)?
        };
        let mut steps = MemorySteps::new(self, collection, csr_changes);

        let edge_coll = edge_crdt_collection(collection);
        let field_lists: Vec<Vec<(&str, loro::LoroValue)>> = edges
            .iter()
            .map(|e| edge_crdt_fields(e.from, e.to, e.label, &e.properties))
            .collect();
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = edge_keys
            .iter()
            .zip(&field_lists)
            .map(|(key, fields)| (key.as_str(), CrdtUnitWrite::Upsert(fields.as_slice())))
            .collect();
        let applied = self.crdt.lock_or_recover().apply_unit(&edge_coll, &rows);
        match applied {
            Ok(unit) => steps.set_unit(unit),
            Err(error) => return Err(steps.revert(error).into()),
        }

        if !history_ops.is_empty()
            && let Err(error) = self.storage.batch_write(&history_ops).await
        {
            return Err(steps.revert(error).into());
        }
        steps.commit();

        self.update_memory_stats();
        Ok(edge_ids)
    }
}

/// Refuse a named valid time on a collection that keeps no edge history.
/// Storing the edge without it would lose the valid time.
fn refuse_valid_time_without_history(
    statement: &str,
    collection: &str,
    edges: &[EdgeInsert<'_>],
) -> Result<(), LiteError> {
    match edges.iter().find(|e| e.valid_from_ms.is_some()) {
        Some(edge) => Err(LiteError::Unsupported {
            detail: format!(
                "{statement}: edge ({})-[{}]->({}) names a valid time, and graph collection \
                 '{collection}' is not bitemporal; Lite keeps edge valid time only in the \
                 history of a bitemporal collection",
                edge.from.as_str(),
                edge.label,
                edge.to.as_str()
            ),
        }),
        None => Ok(()),
    }
}
