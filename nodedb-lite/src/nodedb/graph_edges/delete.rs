// SPDX-License-Identifier: Apache-2.0

//! Prepare edge delete candidates before one owned durable source publication.

use std::collections::HashSet;

use nodedb_types::error::NodeDbResult;
use nodedb_types::id::EdgeId;

use crate::engine::crdt::engine::{CrdtUnitWrite, PreparedCrdtUnit};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::graph::csr_unit::{CsrPass, apply_csr_pass};
use crate::engine::graph::edge::edge_crdt_collection;
use crate::engine::graph::history;
use crate::error::LiteError;
use crate::nodedb::{LockExt, NodeDbLite};
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::check::checked_edge_id;
use super::handles::EdgeUnitHandles;
use super::revert::MemorySteps;

/// The distinct edges of one collection a delete unit removes, each with
/// the key its CRDT row and history rows sit under.
pub(super) type DeleteGroup<'a> = (&'a str, Vec<(&'a EdgeId, String)>);

impl<S: StorageEngine> NodeDbLite<S> {
    /// Delete `edges` from `collection` as one unit. Returns the edges that
    /// were live and are now deleted.
    pub(crate) async fn delete_edge_unit(
        &self,
        statement: &str,
        collection: &str,
        edges: &[EdgeId],
    ) -> NodeDbResult<u64> {
        let live =
            delete_edges(self.edge_unit_handles(), statement, &[(collection, edges)]).await?;
        self.update_memory_stats();
        Ok(live)
    }
}

/// Delete every `(collection, edges)` group as one unit. Returns the edges
/// that were live and are now deleted.
///
/// An edge is named by its endpoints and label: the `seq` of each id is
/// ignored. An edge named twice in one collection counts once.
pub(crate) async fn delete_edges<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    statement: &str,
    groups: &[(&str, &[EdgeId])],
) -> Result<u64, LiteError> {
    if let Some(permit) = handles.permit {
        return delete_edges_admitted(handles, permit, statement, groups).await;
    }
    let guard = handles.admission.admit_mutation().await?;
    let handles = EdgeUnitHandles {
        permit: Some(guard.permit()),
        ..handles
    };
    let result = delete_edges_admitted(handles, guard.permit(), statement, groups).await;
    guard.finish(result)
}

async fn delete_edges_admitted<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    permit: &TextMutationPermit,
    statement: &str,
    groups: &[(&str, &[EdgeId])],
) -> Result<u64, LiteError> {
    let mut seen: HashSet<(&str, String)> = HashSet::new();
    let mut targets: Vec<DeleteGroup<'_>> = Vec::with_capacity(groups.len());
    for &(collection, edges) in groups {
        let mut group: Vec<(&EdgeId, String)> = Vec::with_capacity(edges.len());
        for edge in edges {
            let key = checked_edge_id(statement, &edge.src, &edge.dst, &edge.label)?.to_string();
            if seen.insert((collection, key.clone())) {
                group.push((edge, key));
            }
        }
        if !group.is_empty() {
            targets.push((collection, group));
        }
    }
    if targets.is_empty() {
        return Ok(0);
    }
    // Inside a transaction block the deletes stage until the block's COMMIT.
    if let Some(block) = handles.engine.txn_blocks.block_for(permit) {
        return super::block::stage_deletes(handles, &block, &targets).await;
    }

    // Held to the unit's commit or revert, and dropped after `steps`.
    let collections: Vec<&str> = targets.iter().map(|&(collection, _)| collection).collect();
    handles.admission.commits.check_available()?;
    let gates = handles.gates.lock_all(&collections).await;
    let system_to = next_system_ordinal(permit.ordinal_admission());
    let mut history_ops = Vec::new();
    for &(collection, ref group) in &targets {
        if history::is_bitemporal(handles.storage.as_ref(), collection).await? {
            for (_, key) in group {
                history_ops.extend(
                    history::edge_delete_ops(handles.storage.as_ref(), collection, key, system_to)
                        .await?,
                );
            }
        }
    }

    let mut steps = MemorySteps::new(
        handles.csr.clone(),
        handles.admission.clone(),
        gates,
        handles.graph_memory(),
    );
    let mut units: Vec<PreparedCrdtUnit> = Vec::new();
    let mut live = 0u64;
    for &(collection, ref group) in &targets {
        let csr_edges: Vec<(&str, &str, &str)> = group
            .iter()
            .map(|(e, _)| (e.src.as_str(), e.label.as_str(), e.dst.as_str()))
            .collect();
        if let Err(error) = steps.reserve_pass(collection, &csr_edges) {
            return Err(steps.revert(error));
        }
        let csr_changes = match handles.csr.lock_or_recover().get_mut(collection) {
            Some(csr) => apply_csr_pass(csr, &csr_edges, CsrPass::Remove),
            None => Ok(Vec::new()),
        };
        match csr_changes {
            Ok(changes) => steps.push_csr(collection, changes),
            Err(error) => return Err(steps.revert_csr(error)),
        }

        let edge_coll = edge_crdt_collection(collection);
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = group
            .iter()
            .map(|(_, key)| (key.as_str(), CrdtUnitWrite::Delete))
            .collect();
        let applied = {
            let mut crdt = handles.crdt.lock_or_recover();
            if let Some(unit) = units.iter_mut().find(|unit| unit.collection() == edge_coll) {
                live += group
                    .iter()
                    .filter(|(_, key)| unit.read_deep(key).is_some())
                    .count() as u64;
                crdt.extend_prepared_unit(unit, &rows)
            } else {
                live += group
                    .iter()
                    .filter(|(_, key)| crdt.exists(&edge_coll, key))
                    .count() as u64;
                crdt.prepare_unit(&edge_coll, &rows, true, handles.crdt_memory())
                    .map(|unit| units.push(unit))
            }
        };
        if let Err(error) = applied {
            return Err(steps.revert(error));
        }
    }

    super::publication::publish(handles, units, history_ops, steps, system_to).await?;
    Ok(live)
}
