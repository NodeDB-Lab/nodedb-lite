// SPDX-License-Identifier: Apache-2.0

//! Prepare edge insert candidates before one owned durable source publication.

use nodedb_types::document::Document;
#[cfg(feature = "sql")]
use nodedb_types::error::NodeDbResult;
#[cfg(feature = "sql")]
use nodedb_types::id::EdgeId;
use nodedb_types::id::NodeId;

#[cfg(feature = "sql")]
use crate::engine::crdt::engine::{CrdtUnitWrite, PreparedCrdtUnit};
#[cfg(feature = "sql")]
use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "sql")]
use crate::engine::graph::csr_unit::{CsrEdge, CsrPass};
#[cfg(feature = "sql")]
use crate::engine::graph::edge::{
    edge_crdt_collection, edge_crdt_fields, edge_history_value, edge_weight_of,
};
#[cfg(feature = "sql")]
use crate::engine::graph::history::{self, EdgeValidTime};
#[cfg(feature = "sql")]
use crate::error::LiteError;
#[cfg(feature = "sql")]
use crate::nodedb::{LockExt, NodeDbLite};
#[cfg(feature = "sql")]
use crate::runtime::next_system_ordinal;
#[cfg(feature = "sql")]
use crate::storage::engine::StorageEngine;

#[cfg(feature = "sql")]
use super::check::checked_edge_id;
#[cfg(feature = "sql")]
use super::handles::EdgeUnitHandles;
#[cfg(feature = "sql")]
use super::pending::PendingPasses;

/// One edge of an insert unit.
pub(crate) struct EdgeInsert<'a> {
    pub from: &'a NodeId,
    pub to: &'a NodeId,
    pub label: &'a str,
    /// Parallel edge identifier (`""` for the default simple edge).
    pub edge_id: &'a str,
    pub properties: Option<Document>,
    /// Start of the valid time. `None` makes the edge valid from `i64::MIN`.
    pub valid_from_ms: Option<i64>,
    /// Exclusive end of the valid time. `None` leaves it open.
    pub valid_until_ms: Option<i64>,
}

#[cfg(feature = "sql")]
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
        self.update_memory_stats_for(&[nodedb_mem::EngineId::Graph, nodedb_mem::EngineId::Crdt]);
        Ok(edge_ids)
    }
}

/// Insert every `(collection, edges)` group as one unit. Returns each
/// edge's id, in group order, then input order.
///
/// A named valid time needs a bitemporal collection: Lite keeps valid time
/// only in edge history, which a plain collection does not write.
#[cfg(feature = "sql")]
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

#[cfg(feature = "sql")]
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
    crate::nodedb::check_write_pressure(
        handles.governor,
        &[nodedb_mem::EngineId::Graph, nodedb_mem::EngineId::Crdt],
        statement,
    )?;
    // Inside a transaction block the edges stage until the block's COMMIT.
    if let Some(block) = handles.engine.txn_blocks.block_for(permit) {
        return super::block::stage_inserts(handles, &block, statement, groups).await;
    }

    // Held until the unit's commit resolves. The ordinal comes after them,
    // so units on one collection take their ordinals in commit order.
    let collections: Vec<&str> = groups.iter().map(|&(collection, _)| collection).collect();
    handles.admission.commits.check_available()?;
    let gates = handles.gates.lock_all(&collections).await;
    let system_from = next_system_ordinal(permit.ordinal_admission());
    let mut edge_ids: Vec<EdgeId> = Vec::with_capacity(edge_count);
    let mut valid_times: Vec<EdgeValidTime> = Vec::with_capacity(edge_count);
    for edge in groups.iter().flat_map(|(_, edges)| edges.iter()) {
        edge_ids.push(checked_edge_id(
            statement,
            edge.from,
            edge.to,
            edge.label,
            edge.edge_id,
        )?);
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

    let mut steps = PendingPasses::new(
        handles.csr.clone(),
        handles.csr_published.clone(),
        handles.csr_state.clone(),
        handles.admission.clone(),
        gates,
        handles.graph_memory(),
    );
    let mut units: Vec<PreparedCrdtUnit> = Vec::new();
    let mut at = 0;
    for &(collection, edges) in groups {
        let keys = &edge_keys[at..at + edges.len()];
        at += edges.len();

        let csr_edges: Vec<CsrEdge> = edges
            .iter()
            .map(|e| CsrEdge {
                src: e.from.as_str().to_owned(),
                label: e.label.to_owned(),
                dst: e.to.as_str().to_owned(),
                edge_id: e.edge_id.to_owned(),
                weight: edge_weight_of(&e.properties),
            })
            .collect();
        steps.stage(collection, csr_edges, CsrPass::Add)?;

        let edge_coll = edge_crdt_collection(collection);
        let field_lists = edges
            .iter()
            .map(|e| edge_crdt_fields(e.from, e.to, e.label, &e.properties))
            .collect::<Result<Vec<Vec<(&str, loro::LoroValue)>>, LiteError>>()?;
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = keys
            .iter()
            .zip(&field_lists)
            .map(|(key, fields)| (key.as_str(), CrdtUnitWrite::Upsert(fields.as_slice())))
            .collect();
        let mut crdt = handles.crdt.lock_or_recover();
        if let Some(unit) = units.iter_mut().find(|unit| unit.collection() == edge_coll) {
            crdt.extend_prepared_unit(unit, &rows)?;
        } else {
            units.push(crdt.prepare_unit(&edge_coll, &rows, true, handles.crdt_memory())?);
        }
    }
    steps.check()?;

    super::publication::publish(handles, units, history_ops, steps, system_from).await?;
    Ok(edge_ids)
}

/// Refuse a named valid time on a collection that keeps no edge history.
/// Storing the edge without it would lose the valid time.
#[cfg(feature = "sql")]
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
