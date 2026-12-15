// SPDX-License-Identifier: Apache-2.0

//! Removal of every node label of one graph collection: its source rows in
//! one batch, then its live labels once the batch commits. A purge drops
//! the collection's whole CSR the same way. Purge and the sync
//! re-incarnation path use it, and neither exists on wasm32.

use std::sync::{Arc, Mutex};

use nodedb_mem::ScopedMemory;
use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::prefix_deletes::deletes_under;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::snapshot::SnapshotCore;
use crate::storage::source_commit::PreparedSourcePublication;

use super::CsrIndex;
use super::published::{CsrMap, CsrPublished, cow_csr_mut_replaced, with_csr_write};
use super::tracker::CsrTrackerHandle;
use crate::nodedb::LockExt;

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
    csr: CsrMap,
    csr_published: Arc<Mutex<Arc<CsrPublished>>>,
    csr_state: CsrTrackerHandle,
    snapshots: Arc<SnapshotCore>,
    memory: ScopedMemory,
    collection: String,
}

impl ClearLabels {
    pub(crate) fn new(
        csr: CsrMap,
        csr_published: Arc<Mutex<Arc<CsrPublished>>>,
        csr_state: CsrTrackerHandle,
        snapshots: Arc<SnapshotCore>,
        memory: ScopedMemory,
        collection: &str,
    ) -> Self {
        Self {
            csr,
            csr_published,
            csr_state,
            snapshots,
            memory,
            collection: collection.to_owned(),
        }
    }
}

impl PreparedSourcePublication for ClearLabels {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        let touched = [self.collection.as_str()];
        let changed = with_csr_write(
            &self.csr,
            &self.csr_published,
            &mut notes,
            Some(&touched),
            |map, deferred| {
                let Some(slot) = map.get_mut(&self.collection) else {
                    return false;
                };
                match cow_csr_mut_replaced(slot, &self.memory) {
                    Ok((csr, replaced)) => {
                        if let Some(old) = replaced {
                            deferred.push(old);
                        }
                        remove_all(csr);
                        self.csr_state
                            .lock_or_recover()
                            .mark_dirty_unchanged_bytes(&self.collection);
                        true
                    }
                    Err(error) => {
                        tracing::error!(collection = %self.collection, %error, "graph label clear CoW failed");
                        false
                    }
                }
            },
        );
        if changed {
            self.snapshots.bump_structural(&self.collection);
        }
        notes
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
    csr: CsrMap,
    csr_published: Arc<Mutex<Arc<CsrPublished>>>,
    csr_state: CsrTrackerHandle,
    snapshots: Arc<SnapshotCore>,
    collection: String,
}

impl DropCsr {
    pub(crate) fn new(
        csr: CsrMap,
        csr_published: Arc<Mutex<Arc<CsrPublished>>>,
        csr_state: CsrTrackerHandle,
        snapshots: Arc<SnapshotCore>,
        collection: &str,
    ) -> Self {
        Self {
            csr,
            csr_published,
            csr_state,
            snapshots,
            collection: collection.to_owned(),
        }
    }
}

impl PreparedSourcePublication for DropCsr {
    /// The removed CSR drops after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        let touched = [self.collection.as_str()];
        let removed = with_csr_write(
            &self.csr,
            &self.csr_published,
            &mut notes,
            Some(&touched),
            |map, deferred| {
                if let Some(old) = map.remove(&self.collection) {
                    deferred.push(old);
                    self.csr_state
                        .lock_or_recover()
                        .record_dropped(&self.collection);
                    true
                } else {
                    false
                }
            },
        );
        if removed {
            self.snapshots.bump_structural(&self.collection);
        }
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
