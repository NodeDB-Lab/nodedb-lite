// SPDX-License-Identifier: Apache-2.0

//! Prepare edge insert candidates before one owned durable source publication.

use nodedb_types::document::Document;
use nodedb_types::error::NodeDbResult;
use nodedb_types::id::{EdgeId, NodeId};

use crate::engine::crdt::engine::{CrdtUnitWrite, PreparedCrdtUnit};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::graph::csr_unit::{CsrPass, apply_csr_pass};
use crate::engine::graph::edge::{edge_crdt_collection, edge_crdt_fields, edge_history_value};
use crate::engine::graph::history::{self, EdgeValidTime};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::check::checked_edge_id;
use super::handles::EdgeUnitHandles;
use super::revert::MemorySteps;

/// One edge of an insert unit.
pub(crate) struct EdgeInsert<'a> {
    pub from: &'a NodeId,
    pub to: &'a NodeId,
    pub label: &'a str,
    pub properties: Option<Document>,
    /// Start of the valid time. `None` makes the edge valid from `i64::MIN`.
    pub valid_from_ms: Option<i64>,
    /// Exclusive end of the valid time. `None` leaves it open.
    pub valid_until_ms: Option<i64>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Insert `edges` into `collection` as one unit. Returns each edge's id,
    /// in input order.
    pub(crate) async fn insert_edge_unit(
        &self,
        statement: &str,
        collection: &str,
        edges: &[EdgeInsert<'_>],
    ) -> NodeDbResult<Vec<EdgeId>> {
        let edge_ids =
            insert_edges(self.edge_unit_handles(), statement, &[(collection, edges)]).await?;
        self.update_memory_stats();
        Ok(edge_ids)
    }
}

/// Insert every `(collection, edges)` group as one unit. Returns each
/// edge's id, in group order, then input order.
///
/// A named valid time needs a bitemporal collection: Lite keeps valid time
/// only in edge history, which a plain collection does not write.
pub(crate) async fn insert_edges<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    statement: &str,
    groups: &[(&str, &[EdgeInsert<'_>])],
) -> Result<Vec<EdgeId>, LiteError> {
    if let Some(permit) = handles.permit {
        return insert_edges_admitted(handles, permit, statement, groups).await;
    }
    let guard = handles.admission.admit_mutation().await?;
    let handles = EdgeUnitHandles {
        permit: Some(guard.permit()),
        ..handles
    };
    let result = insert_edges_admitted(handles, guard.permit(), statement, groups).await;
    guard.finish(result)
}

async fn insert_edges_admitted<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    permit: &TextMutationPermit,
    statement: &str,
    groups: &[(&str, &[EdgeInsert<'_>])],
) -> Result<Vec<EdgeId>, LiteError> {
    let edge_count: usize = groups.iter().map(|(_, edges)| edges.len()).sum();
    if edge_count == 0 {
        return Ok(Vec::new());
    }
    if handles.governor.worst_engine_pressure() == nodedb_mem::PressureLevel::Emergency {
        return Err(LiteError::Backpressure {
            detail: format!("{statement} rejected: memory governor is at Emergency pressure"),
        });
    }
    // Inside a transaction block the edges stage until the block's COMMIT.
    if let Some(block) = handles.engine.txn_blocks.block_for(permit) {
        return super::block::stage_inserts(handles, &block, statement, groups).await;
    }

    // Held to the unit's commit or revert, and dropped after `steps`. The
    // ordinal comes after them, so units on one collection take their
    // ordinals in commit order.
    let collections: Vec<&str> = groups.iter().map(|&(collection, _)| collection).collect();
    handles.admission.commits.check_available()?;
    let gates = handles.gates.lock_all(&collections).await;
    let system_from = next_system_ordinal(permit.ordinal_admission());
    let mut edge_ids: Vec<EdgeId> = Vec::with_capacity(edge_count);
    let mut valid_times: Vec<EdgeValidTime> = Vec::with_capacity(edge_count);
    for edge in groups.iter().flat_map(|(_, edges)| edges.iter()) {
        edge_ids.push(checked_edge_id(statement, edge.from, edge.to, edge.label)?);
        valid_times.push(EdgeValidTime::resolve(
            edge.valid_from_ms,
            edge.valid_until_ms,
        )?);
    }
    let edge_keys: Vec<String> = edge_ids.iter().map(EdgeId::to_string).collect();

    let mut history_ops = Vec::new();
    let mut at = 0;
    for &(collection, edges) in groups {
        let keys = &edge_keys[at..at + edges.len()];
        let valids = &valid_times[at..at + edges.len()];
        at += edges.len();
        if history::is_bitemporal(handles.storage.as_ref(), collection).await? {
            for ((edge, key), valid) in edges.iter().zip(keys).zip(valids) {
                let props = edge_history_value(edge.from, edge.to, edge.label, &edge.properties);
                history_ops.push(history::edge_insert_op(
                    collection,
                    key,
                    &props,
                    system_from,
                    *valid,
                )?);
            }
        } else {
            refuse_valid_time_without_history(statement, collection, edges)?;
        }
    }

    let memory = handles.graph_memory();
    let mut steps = MemorySteps::new(
        handles.csr.clone(),
        handles.admission.clone(),
        gates,
        handles.graph_memory(),
    );
    let mut units: Vec<PreparedCrdtUnit> = Vec::new();
    let mut at = 0;
    for &(collection, edges) in groups {
        let keys = &edge_keys[at..at + edges.len()];
        at += edges.len();

        let csr_edges: Vec<(&str, &str, &str)> = edges
            .iter()
            .map(|e| (e.from.as_str(), e.label, e.to.as_str()))
            .collect();
        if let Err(error) = steps.reserve_pass(collection, &csr_edges) {
            return Err(steps.revert(error));
        }
        let csr_changes = {
            let mut csr_map = handles.csr.lock_or_recover();
            let csr = csr_map
                .entry(collection.to_string())
                .or_insert_with(|| CsrIndex::new(memory.clone()));
            apply_csr_pass(csr, &csr_edges, CsrPass::Add)
        };
        match csr_changes {
            Ok(changes) => steps.push_csr(collection, changes),
            Err(error) => return Err(steps.revert_csr(error)),
        }

        let edge_coll = edge_crdt_collection(collection);
        let field_lists = match edges
            .iter()
            .map(|e| edge_crdt_fields(e.from, e.to, e.label, &e.properties))
            .collect::<Result<Vec<Vec<(&str, loro::LoroValue)>>, LiteError>>()
        {
            Ok(field_lists) => field_lists,
            Err(error) => return Err(steps.revert(error)),
        };
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = keys
            .iter()
            .zip(&field_lists)
            .map(|(key, fields)| (key.as_str(), CrdtUnitWrite::Upsert(fields.as_slice())))
            .collect();
        let applied = {
            let mut crdt = handles.crdt.lock_or_recover();
            if let Some(unit) = units.iter_mut().find(|unit| unit.collection() == edge_coll) {
                crdt.extend_prepared_unit(unit, &rows)
            } else {
                crdt.prepare_unit(&edge_coll, &rows, true, handles.crdt_memory())
                    .map(|unit| units.push(unit))
            }
        };
        if let Err(error) = applied {
            return Err(steps.revert(error));
        }
    }

    super::publication::publish(handles, units, history_ops, steps, system_from).await?;
    Ok(edge_ids)
}

/// Refuse a named valid time on a collection that keeps no edge history.
/// Storing the edge without it would lose the valid time.
pub(super) fn refuse_valid_time_without_history(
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
