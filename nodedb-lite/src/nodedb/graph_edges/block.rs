// SPDX-License-Identifier: Apache-2.0

//! Edge units inside a transaction block.
//!
//! An edge write of a block stages its CRDT row in the block's native
//! candidate, and its CSR pass and edge history in the block's graph
//! state. The block's COMMIT applies every pass to the live CSR under the
//! edge gates, with the undo [`MemorySteps`] keeps for a single unit.

use nodedb_types::id::EdgeId;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::graph::csr_unit::{CsrPass, apply_csr_pass};
use crate::engine::graph::edge::{edge_crdt_collection, edge_crdt_fields, edge_history_value};
use crate::engine::graph::history::{self, EdgeValidTime};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::query::txn::block::{BlockState, TxnBlock};
use crate::query::txn::graph::StagedPass;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::check::checked_edge_id;
use super::delete::DeleteGroup;
use super::handles::EdgeUnitHandles;
use super::insert::{EdgeInsert, refuse_valid_time_without_history};
use super::revert::MemorySteps;

/// Stage every `(collection, edges)` insert group into `block`. Returns
/// each edge's id, in group order, then input order.
pub(super) async fn stage_inserts<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    block: &TxnBlock,
    statement: &str,
    groups: &[(&str, &[EdgeInsert<'_>])],
) -> Result<Vec<EdgeId>, LiteError> {
    let permit = handles.permit.ok_or_else(|| LiteError::BadRequest {
        detail: "a staged edge write requires the block's mutation admission".into(),
    })?;
    let system_from = next_system_ordinal(permit.ordinal_admission());
    let mut edge_ids = Vec::new();
    let mut planned = Vec::new();
    for &(collection, edges) in groups {
        let bitemporal = history::is_bitemporal(handles.storage.as_ref(), collection).await?;
        if !bitemporal {
            refuse_valid_time_without_history(statement, collection, edges)?;
        }
        for edge in edges {
            let id = checked_edge_id(statement, edge.from, edge.to, edge.label)?;
            let valid = EdgeValidTime::resolve(edge.valid_from_ms, edge.valid_until_ms)?;
            planned.push((collection, edge, id.to_string(), valid, bitemporal));
            edge_ids.push(id);
        }
    }
    let mut state = block.state()?;
    state.begin_write(handles.engine, permit).await?;
    let BlockState { history, graph, .. } = &mut *state;
    let history = history.as_mut().ok_or_else(|| LiteError::Corrupted {
        detail: "an edge write found its block without a candidate".into(),
    })?;
    for &(collection, _) in groups {
        history
            .join(handles.engine, &edge_crdt_collection(collection))
            .await?;
    }
    for (collection, edge, key, valid, bitemporal) in &planned {
        let fields = edge_crdt_fields(edge.from, edge.to, edge.label, &edge.properties)?;
        {
            let mut crdt = handles.crdt.lock_or_recover();
            history.apply(
                &mut crdt,
                &edge_crdt_collection(collection),
                &[(key.as_str(), CrdtUnitWrite::Upsert(fields.as_slice()))],
            )?;
        }
        if *bitemporal {
            let props = edge_history_value(edge.from, edge.to, edge.label, &edge.properties);
            graph.record_insert(
                collection,
                key,
                history::edge_insert_op(collection, key, &props, system_from, *valid)?,
            );
        }
    }
    for &(collection, edges) in groups {
        let pass = edges
            .iter()
            .map(|edge| {
                (
                    edge.from.as_str().to_owned(),
                    edge.label.to_owned(),
                    edge.to.as_str().to_owned(),
                )
            })
            .collect();
        graph.record_pass(collection, pass, CsrPass::Add);
    }
    Ok(edge_ids)
}

/// Stage every delete group into `block`. Returns the edges that were live
/// in the block's view and are now deleted.
pub(super) async fn stage_deletes<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    block: &TxnBlock,
    targets: &[DeleteGroup<'_>],
) -> Result<u64, LiteError> {
    let permit = handles.permit.ok_or_else(|| LiteError::BadRequest {
        detail: "a staged edge delete requires the block's mutation admission".into(),
    })?;
    let system_to = next_system_ordinal(permit.ordinal_admission());
    let mut state = block.state()?;
    state.begin_write(handles.engine, permit).await?;
    let BlockState { history, graph, .. } = &mut *state;
    let history = history.as_mut().ok_or_else(|| LiteError::Corrupted {
        detail: "an edge delete found its block without a candidate".into(),
    })?;
    let mut live = 0u64;
    for (collection, group) in targets {
        let edge_coll = edge_crdt_collection(collection);
        history.join(handles.engine, &edge_coll).await?;
        let bitemporal = history::is_bitemporal(handles.storage.as_ref(), collection).await?;
        for (_, key) in group {
            let exists = match history.touched_document(&edge_coll, key) {
                Some(row) => row.is_some(),
                None => handles.crdt.lock_or_recover().exists(&edge_coll, key),
            };
            live += u64::from(exists);
            if bitemporal {
                let ends =
                    history::edge_delete_ops(handles.storage.as_ref(), collection, key, system_to)
                        .await?;
                graph.record_delete(collection, key, ends);
            }
        }
        {
            let rows: Vec<(&str, CrdtUnitWrite<'_>)> = group
                .iter()
                .map(|(_, key)| (key.as_str(), CrdtUnitWrite::Delete))
                .collect();
            let mut crdt = handles.crdt.lock_or_recover();
            history.apply(&mut crdt, &edge_coll, &rows)?;
        }
        let pass = group
            .iter()
            .map(|(edge, _)| {
                (
                    edge.src.as_str().to_owned(),
                    edge.label.clone(),
                    edge.dst.as_str().to_owned(),
                )
            })
            .collect();
        graph.record_pass(collection, pass, CsrPass::Remove);
    }
    Ok(live)
}

/// Apply a block's staged `passes` to the live CSR, in order, under the
/// edge gates of every collection they write.
///
/// The returned finalizer holds the gates and the undo of each pass until
/// the block's batch resolves. An absent batch reverts every pass.
pub(crate) async fn apply_block_passes<S: StorageEngine>(
    handles: EdgeUnitHandles<'_, S>,
    passes: &[StagedPass],
) -> Result<Box<dyn SourceCommitFinalizer>, LiteError> {
    let collections: Vec<&str> = passes.iter().map(|pass| pass.collection.as_str()).collect();
    handles.admission.commits.check_available()?;
    let gates = handles.gates.lock_all(&collections).await;
    let memory = handles.graph_memory();
    let mut steps = MemorySteps::new(
        handles.csr.clone(),
        handles.admission.clone(),
        gates,
        handles.graph_memory(),
    );
    for staged in passes {
        let edges: Vec<(&str, &str, &str)> = staged
            .edges
            .iter()
            .map(|(src, label, dst)| (src.as_str(), label.as_str(), dst.as_str()))
            .collect();
        if let Err(error) = steps.reserve_pass(&staged.collection, &edges) {
            return Err(steps.revert(error));
        }
        let changes = {
            let mut csr_map = handles.csr.lock_or_recover();
            match staged.pass {
                CsrPass::Add => {
                    let csr = csr_map
                        .entry(staged.collection.clone())
                        .or_insert_with(|| CsrIndex::new(memory.clone()));
                    apply_csr_pass(csr, &edges, CsrPass::Add)
                }
                CsrPass::Remove => match csr_map.get_mut(&staged.collection) {
                    Some(csr) => apply_csr_pass(csr, &edges, CsrPass::Remove),
                    None => Ok(Vec::new()),
                },
            }
        };
        match changes {
            Ok(changes) => steps.push_csr(&staged.collection, changes),
            Err(error) => return Err(steps.revert_csr(error)),
        }
    }
    Ok(Box::new(steps))
}
