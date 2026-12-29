// SPDX-License-Identifier: Apache-2.0

//! A block's own edge writes, as its traversals see them and its COMMIT
//! applies them.
//!
//! An edge write inside a block stages its CRDT row in the block's native
//! candidate and records here:
//! - the CSR pass it makes, in statement order;
//! - on a bitemporal collection, the edge history writes.
//!
//! The live CSR takes these changes only after the block's batch commits,
//! as a single edge write does. A traversal inside the block walks a
//! private copy of the live CSR with the staged changes on it.

use std::collections::BTreeMap;
#[cfg(feature = "sql")]
use std::collections::HashMap;
#[cfg(feature = "sql")]
use std::sync::{Arc, Mutex};

use nodedb_mem::ScopedMemory;

use crate::engine::graph::csr_unit::{CsrEdge, CsrPass, StagedPass};
use crate::engine::graph::index::CsrIndex;
pub(crate) use crate::engine::graph::published::CsrMap;
#[cfg(feature = "sql")]
use crate::engine::graph::published::csr_collections_view;
use crate::engine::graph::published::fork_csr;
use crate::error::LiteError;
#[cfg(feature = "sql")]
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
#[cfg(feature = "sql")]
use crate::query::engine::LiteQueryEngine;
#[cfg(feature = "sql")]
use crate::storage::engine::StorageEngine;
use crate::storage::engine::WriteOp;

#[cfg(feature = "sql")]
use super::block::TxnBlock;

/// One node label change. Its batch stores the node's label source row.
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
    pub(crate) fn record_pass(&mut self, collection: &str, edges: Vec<CsrEdge>, pass: CsrPass) {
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

    /// The edge history writes, the node label source rows and the live CSR
    /// change of the block's COMMIT.
    ///
    /// The CSR passes and node label changes are checked now, under the
    /// edge gates of every written collection. The returned finalizer
    /// applies them once the batch commits, and drops them otherwise.
    #[cfg(feature = "sql")]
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
        let mut commit = crate::nodedb::graph_edges::apply_block_passes(
            engine.edge_unit_handles(),
            passes,
            labels,
        )
        .await?;
        commit
            .writes
            .extend(ends.into_values().chain(inserts.into_values()).flatten());
        Ok(commit)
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
            Some(live) => fork_csr(live, &memory)?,
            None => CsrIndex::new(memory),
        };
        for staged in self
            .passes
            .iter()
            .filter(|pass| pass.collection == collection)
        {
            staged.apply_to_csr(&mut fork)?;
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
    #[cfg(feature = "sql")]
    fn collections(&self) -> impl Iterator<Item = &String> {
        self.passes
            .iter()
            .map(|pass| &pass.collection)
            .chain(self.labels.iter().map(|change| &change.collection))
    }
}

/// The parts of a block's COMMIT its edge and node label writes add.
#[cfg(feature = "sql")]
pub(crate) struct GraphCommit {
    /// The edge history writes and node label source rows the batch carries.
    pub(crate) writes: Vec<WriteOp>,
    /// The checked CSR changes, applied once the batch commits.
    pub(crate) steps: Box<dyn SourceCommitFinalizer>,
}

/// Apply one node label change to `csr`.
///
/// Fails with `ProgramLimitExceeded` for a label past the distinct node
/// label bitset of the CSR, which stores no such label.
pub(crate) fn apply_labels(csr: &mut CsrIndex, change: &StagedLabels) -> Result<(), LiteError> {
    for label in &change.labels {
        if change.set {
            let installed =
                csr.add_node_label(&change.node, label)
                    .map_err(|error| LiteError::Storage {
                        detail: error.to_string(),
                    })?;
            if !installed {
                return Err(LiteError::ProgramLimitExceeded {
                    detail: format!(
                        "label '{label}' of node '{}' passes the distinct node labels of its CSR. Reuse an existing label",
                        change.node
                    ),
                });
            }
        } else {
            csr.remove_node_label(&change.node, label);
        }
    }
    Ok(())
}

/// The CSR map a live graph read inside `block` walks: a copy of `live`
/// with the block's edge writes on it. `None` when the block wrote no edge,
/// so `live` answers.
///
/// A read can name several collections, as a MATCH pattern does, so every
/// collection of `live` copies.
#[cfg(feature = "sql")]
pub(crate) fn overlay_map(
    block: &TxnBlock,
    live: &CsrMap,
    memory: &ScopedMemory,
) -> Result<Option<CsrMap>, LiteError> {
    let state = block.state()?;
    if state.graph.is_empty() {
        return Ok(None);
    }
    let base = csr_collections_view(live)?;
    let mut copied: HashMap<String, Arc<CsrIndex>> = HashMap::new();
    for (collection, csr) in base {
        copied.insert(
            collection.clone(),
            Arc::new(
                state
                    .graph
                    .overlay(&collection, Some(&csr), memory.clone())?,
            ),
        );
    }
    for collection in state.graph.collections() {
        if !copied.contains_key(collection) {
            let csr = state.graph.overlay(collection, None, memory.clone())?;
            copied.insert(collection.clone(), Arc::new(csr));
        }
    }
    Ok(Some(Arc::new(Mutex::new(copied))))
}

/// The CSR map a live graph read on this task walks: the overlay of the
/// task's block, else `live`.
#[cfg(feature = "sql")]
pub(crate) fn live_view(live: &CsrMap, memory: &ScopedMemory) -> Result<CsrMap, LiteError> {
    match super::scope::scoped_block() {
        Some(block) => Ok(overlay_map(&block, live, memory)?.unwrap_or_else(|| Arc::clone(live))),
        None => Ok(Arc::clone(live)),
    }
}
