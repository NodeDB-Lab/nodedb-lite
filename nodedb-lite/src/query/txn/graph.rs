// SPDX-License-Identifier: Apache-2.0

//! A block's own edge writes, as its traversals see them and its COMMIT
//! applies them.
//!
//! An edge write inside a block stages its CRDT row in the block's native
//! candidate and records here:
//! - the CSR pass it makes, in statement order;
//! - on a bitemporal collection, the edge history writes.
//!
//! The live CSR changes only at COMMIT, under the collections' edge gates,
//! with the same undo a single edge write keeps. A traversal inside the
//! block walks a private copy of the live CSR with the staged passes on it.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};

use nodedb_mem::ScopedMemory;

use crate::engine::graph::csr_unit::{CsrPass, apply_csr_pass};
use crate::engine::graph::index::CsrIndex;
use crate::error::LiteError;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};

use super::block::TxnBlock;

/// One CSR pass of a staged edge write.
#[derive(Clone, Debug)]
pub(crate) struct StagedPass {
    pub(crate) collection: String,
    /// Each `(src, label, dst)` edge of the pass.
    pub(crate) edges: Vec<(String, String, String)>,
    pub(crate) pass: CsrPass,
}

/// One node label change of a block. Node labels live in the CSR only.
#[derive(Clone, Debug)]
pub(crate) struct StagedLabels {
    pub(crate) collection: String,
    pub(crate) node: String,
    pub(crate) labels: Vec<String>,
    /// `true` adds the labels, `false` removes them.
    pub(crate) set: bool,
}

/// The edge writes of one block.
#[derive(Clone, Default)]
pub(crate) struct StagedGraph {
    passes: Vec<StagedPass>,
    labels: Vec<StagedLabels>,
    /// The history version each staged insert opens, per collection and edge key.
    inserts: BTreeMap<(String, String), Vec<WriteOp>>,
    /// The writes that end the stored versions of each deleted edge.
    ends: BTreeMap<(String, String), Vec<WriteOp>>,
}

impl StagedGraph {
    /// Whether the block wrote no edge.
    pub(crate) fn is_empty(&self) -> bool {
        self.passes.is_empty()
            && self.labels.is_empty()
            && self.inserts.is_empty()
            && self.ends.is_empty()
    }

    /// Record a node label change of `node` in graph collection `collection`.
    pub(crate) fn record_labels(&mut self, change: StagedLabels) {
        self.labels.push(change);
    }

    /// Record the CSR pass of one staged edge write.
    pub(crate) fn record_pass(
        &mut self,
        collection: &str,
        edges: Vec<(String, String, String)>,
        pass: CsrPass,
    ) {
        if !edges.is_empty() {
            self.passes.push(StagedPass {
                collection: collection.to_owned(),
                edges,
                pass,
            });
        }
    }

    /// Record the history version a staged insert of edge `key` opens.
    pub(crate) fn record_insert(&mut self, collection: &str, key: &str, write: WriteOp) {
        self.inserts
            .entry((collection.to_owned(), key.to_owned()))
            .or_default()
            .push(write);
    }

    /// Record the delete of edge `key`. A version a staged insert opened
    /// never becomes visible, so it drops. `ends` closes each stored version.
    pub(crate) fn record_delete(&mut self, collection: &str, key: &str, ends: Vec<WriteOp>) {
        let slot = (collection.to_owned(), key.to_owned());
        self.inserts.remove(&slot);
        self.ends.insert(slot, ends);
    }

    /// The edge history writes and the live CSR change of the block's COMMIT.
    ///
    /// The CSR passes apply now, under the edge gates of every written
    /// collection. The returned finalizer keeps their undo until the batch
    /// resolves, and reverts them when it is absent.
    pub(crate) async fn prepare_commit<S: StorageEngine>(
        self,
        engine: &LiteQueryEngine<S>,
    ) -> Result<GraphCommit, LiteError> {
        let Self {
            passes,
            labels,
            inserts,
            ends,
        } = self;
        let steps =
            crate::nodedb::graph_edges::apply_block_passes(engine.edge_unit_handles(), &passes)
                .await?;
        let writes = ends
            .into_values()
            .chain(inserts.into_values())
            .flatten()
            .collect();
        Ok(GraphCommit {
            writes,
            steps,
            labels,
        })
    }

    /// A private copy of `live`, the CSR of `collection`, with the block's
    /// passes and node label changes on it.
    pub(crate) fn overlay(
        &self,
        collection: &str,
        live: Option<&CsrIndex>,
        memory: ScopedMemory,
    ) -> Result<CsrIndex, LiteError> {
        let mut fork = match live {
            Some(live) => fork(live, memory)?,
            None => CsrIndex::new(memory),
        };
        for staged in self
            .passes
            .iter()
            .filter(|pass| pass.collection == collection)
        {
            let edges: Vec<(&str, &str, &str)> = staged
                .edges
                .iter()
                .map(|(src, label, dst)| (src.as_str(), label.as_str(), dst.as_str()))
                .collect();
            apply_csr_pass(&mut fork, &edges, staged.pass).map_err(|error| *error.cause)?;
        }
        for change in self
            .labels
            .iter()
            .filter(|change| change.collection == collection)
        {
            apply_labels(&mut fork, change)?;
        }
        Ok(fork)
    }

    /// Every graph collection the block changed.
    fn collections(&self) -> impl Iterator<Item = &String> {
        self.passes
            .iter()
            .map(|pass| &pass.collection)
            .chain(self.labels.iter().map(|change| &change.collection))
    }
}

/// The parts of a block's COMMIT its edge writes add.
pub(crate) struct GraphCommit {
    /// The edge history writes the batch carries.
    pub(crate) writes: Vec<WriteOp>,
    /// The undo of the CSR passes, held until the batch resolves.
    pub(crate) steps: Box<dyn SourceCommitFinalizer>,
    /// The node label changes the live CSR takes once the batch is durable.
    pub(crate) labels: Vec<StagedLabels>,
}

impl GraphCommit {
    /// Apply the node label changes to `live`. Node labels live in the CSR
    /// only, so they change once the batch is durable.
    pub(crate) fn apply_labels(
        labels: &[StagedLabels],
        live: &CsrMap,
        memory: &ScopedMemory,
    ) -> Result<(), LiteError> {
        let mut map = live.lock().map_err(|_| LiteError::LockPoisoned)?;
        for change in labels {
            if !change.set && !map.contains_key(&change.collection) {
                continue;
            }
            let csr = map
                .entry(change.collection.clone())
                .or_insert_with(|| CsrIndex::new(memory.clone()));
            apply_labels(csr, change)?;
        }
        Ok(())
    }
}

/// Apply one node label change to `csr`.
fn apply_labels(csr: &mut CsrIndex, change: &StagedLabels) -> Result<(), LiteError> {
    for label in &change.labels {
        if change.set {
            csr.add_node_label(&change.node, label)
                .map_err(|error| LiteError::Storage {
                    detail: error.to_string(),
                })?;
        } else {
            csr.remove_node_label(&change.node, label);
        }
    }
    Ok(())
}

/// A copy of `live` with its edges and node labels.
fn fork(live: &CsrIndex, memory: ScopedMemory) -> Result<CsrIndex, LiteError> {
    let graph_error = |detail: String| LiteError::Storage {
        detail: format!("copying the CSR for a transaction read failed: {detail}"),
    };
    let bytes = live
        .checkpoint_to_bytes()
        .map_err(|error| graph_error(error.to_string()))?;
    let mut fork = CsrIndex::from_checkpoint(&bytes, memory)
        .map_err(|error| graph_error(error.to_string()))?
        .ok_or_else(|| graph_error("the checkpoint copy holds no CSR header".into()))?;
    for (node, labels) in live.labeled_nodes() {
        for label in labels {
            fork.add_node_label(node, label)
                .map_err(|error| graph_error(error.to_string()))?;
        }
    }
    Ok(fork)
}

/// A CSR map, as every graph read takes it.
pub(crate) type CsrMap = Arc<Mutex<HashMap<String, CsrIndex>>>;

/// The CSR map a live graph read inside `block` walks: a copy of `live`
/// with the block's edge writes on it. `None` when the block wrote no edge,
/// so `live` answers.
///
/// A read can name several collections, as a MATCH pattern does, so every
/// collection of `live` copies.
pub(crate) fn overlay_map(
    block: &TxnBlock,
    live: &CsrMap,
    memory: &ScopedMemory,
) -> Result<Option<CsrMap>, LiteError> {
    let state = block.state()?;
    if state.graph.is_empty() {
        return Ok(None);
    }
    let mut copied = HashMap::new();
    {
        let live = live.lock().map_err(|_| LiteError::LockPoisoned)?;
        for (collection, csr) in live.iter() {
            copied.insert(
                collection.clone(),
                state.graph.overlay(collection, Some(csr), memory.clone())?,
            );
        }
    }
    for collection in state.graph.collections() {
        if !copied.contains_key(collection) {
            let csr = state.graph.overlay(collection, None, memory.clone())?;
            copied.insert(collection.clone(), csr);
        }
    }
    Ok(Some(Arc::new(Mutex::new(copied))))
}

/// The CSR map a live graph read on this task walks: the overlay of the
/// task's block, else `live`.
pub(crate) fn live_view(live: &CsrMap, memory: &ScopedMemory) -> Result<CsrMap, LiteError> {
    match super::scope::scoped_block() {
        Some(block) => Ok(overlay_map(&block, live, memory)?.unwrap_or_else(|| Arc::clone(live))),
        None => Ok(Arc::clone(live)),
    }
}
