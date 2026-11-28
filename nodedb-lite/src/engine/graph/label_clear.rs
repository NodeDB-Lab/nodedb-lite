// SPDX-License-Identifier: Apache-2.0

//! Removal of every node label of one graph collection: its source rows in
//! one batch, then its live labels once the batch commits. A purge drops
//! the collection's whole CSR the same way. Purge and the sync
//! re-incarnation path use it, and neither exists on wasm32.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::CsrIndex;

/// The writes that remove every node label source row of `collection`, with
/// the incomplete CSR checkpoint state when there is one.
pub(crate) async fn collection_deletes<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Vec<WriteOp>, LiteError> {
    let mut deletes = deletes_under(
        storage,
        Namespace::Graph,
        &super::node_labels::collection_prefix(collection)?,
    )
    .await?;
    if !deletes.is_empty() {
        deletes.push(super::checkpoint::incomplete_op()?);
    }
    Ok(deletes)
}

/// The publication of a batch that removes every node label source row of
/// one collection. It removes the live labels once the batch commits.
pub(crate) struct ClearLabels {
    csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
    collection: String,
}

impl ClearLabels {
    pub(crate) fn new(csr: Arc<Mutex<HashMap<String, CsrIndex>>>, collection: &str) -> Self {
        Self {
            csr,
            collection: collection.to_owned(),
        }
    }
}

impl PreparedSourcePublication for ClearLabels {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        if let Some(csr) = self.csr.lock_or_recover().get_mut(&self.collection) {
            remove_all(csr);
        }
        PublishNotes::new()
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

/// The publication of a batch that removes every source row of one graph
/// collection. It removes the collection's live CSR, with its nodes, edges
/// and labels, once the batch commits.
pub(crate) struct DropCsr {
    csr: Arc<Mutex<HashMap<String, CsrIndex>>>,
    collection: String,
}

impl DropCsr {
    pub(crate) fn new(csr: Arc<Mutex<HashMap<String, CsrIndex>>>, collection: &str) -> Self {
        Self {
            csr,
            collection: collection.to_owned(),
        }
    }
}

impl PreparedSourcePublication for DropCsr {
    /// The removed CSR drops after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let removed = self.csr.lock_or_recover().remove(&self.collection);
        let mut notes = PublishNotes::new();
        notes.defer_drop(removed);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

/// Remove every node label of `csr`. Its nodes and edges stay.
fn remove_all(csr: &mut CsrIndex) {
    let labeled: Vec<(String, Vec<String>)> = csr
        .labeled_nodes()
        .into_iter()
        .map(|(node, labels)| {
            let labels = labels.into_iter().map(str::to_owned).collect();
            (node.to_owned(), labels)
        })
        .collect();
    for (node, labels) in labeled {
        for label in labels {
            csr.remove_node_label(&node, &label);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::graph_ops::test_memory as memory;

    #[test]
    fn remove_all_keeps_nodes_and_edges() {
        let mut csr = CsrIndex::new(memory());
        csr.add_edge("a", "E", "b").unwrap();
        csr.add_node_label("a", "L").unwrap();
        remove_all(&mut csr);
        assert!(csr.labeled_nodes().is_empty());
        assert!(csr.contains_node("a"));
    }
}
