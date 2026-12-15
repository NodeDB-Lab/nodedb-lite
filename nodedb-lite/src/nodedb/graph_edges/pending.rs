// SPDX-License-Identifier: Apache-2.0

//! The CSR changes of an edge or node label unit, held until its durable
//! commit.
//!
//! A unit stages each CSR pass and node label change here and checks the
//! set before handoff. The live CSR takes them only when the source batch
//! commits, so a reader outside the unit never sees an uncommitted edge or
//! label. An absent or unknown batch drops them, and the live CSR stays as
//! it was.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use nodedb_mem::{ReservationToken, ScopedMemory};

use crate::engine::fts::FtsState;
use crate::engine::graph::csr_unit::{CsrEdge, CsrPass, StagedPass, check_csr_growth};
use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::node_labels::{MAX_NODE_LABEL_NAMES, NodeLabelRows};
use crate::engine::graph::published::{CsrMap, CsrPublished, cow_csr_mut_replaced, with_csr_write};
use crate::engine::graph::tracker::{CsrTrackerHandle, tracked_apply_labels, tracked_apply_pass};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::query::txn::graph::StagedLabels;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::gate::EdgeWriteGuard;

/// The staged CSR passes and node label changes of one unit, with the edge
/// gates and the memory they hold until the commit resolves.
pub(super) struct PendingPasses {
    csr: CsrMap,
    csr_published: Arc<Mutex<Arc<CsrPublished>>>,
    csr_state: CsrTrackerHandle,
    fts: Arc<FtsState>,
    _gates: Vec<EdgeWriteGuard>,
    memory: ScopedMemory,
    reservations: Vec<ReservationToken>,
    passes: Vec<StagedPass>,
    labels: Vec<StagedLabels>,
}

impl PendingPasses {
    pub(super) fn new(
        csr: CsrMap,
        csr_published: Arc<Mutex<Arc<CsrPublished>>>,
        csr_state: CsrTrackerHandle,
        fts: Arc<FtsState>,
        gates: Vec<EdgeWriteGuard>,
        memory: ScopedMemory,
    ) -> Self {
        Self {
            csr,
            csr_published,
            csr_state,
            fts,
            _gates: gates,
            memory,
            reservations: Vec::new(),
            passes: Vec::new(),
            labels: Vec::new(),
        }
    }

    /// Stage `pass` over `edges` of `collection`. Graph memory holds the
    /// staged identifiers until the commit resolves.
    pub(super) fn stage(
        &mut self,
        collection: &str,
        edges: Vec<CsrEdge>,
        pass: CsrPass,
    ) -> Result<(), LiteError> {
        self.stage_pass(StagedPass {
            collection: collection.to_owned(),
            edges,
            pass,
        })
    }

    /// Stage `staged`, as [`Self::stage`] does.
    pub(super) fn stage_pass(&mut self, staged: StagedPass) -> Result<(), LiteError> {
        if staged.edges.is_empty() {
            return Ok(());
        }
        let bytes = staged
            .edges
            .iter()
            .fold(staged.collection.len(), |bytes, edge| {
                bytes
                    .saturating_add(edge.src.len())
                    .saturating_add(edge.label.len())
                    .saturating_add(edge.dst.len())
                    .saturating_add(edge.edge_id.len())
                    .saturating_add(std::mem::size_of::<CsrEdge>())
            });
        let reservation = self.memory.reserve(bytes).map_err(|error| LiteError::Backpressure {
            detail: format!("staging graph edge identifiers needs {bytes} bytes: {error}. Increase the graph memory budget"),
        })?;
        self.reservations.push(reservation);
        self.passes.push(staged);
        Ok(())
    }

    /// Stage the node label changes `labels`, applied after the passes.
    ///
    /// Returns the source row writes of the batch: the whole label set of
    /// each changed node, read from `storage` and changed in order. The
    /// unit holds the edge gates of every changed collection, so no other
    /// label write changes a row between this read and the commit.
    pub(super) async fn stage_labels<S: StorageEngine>(
        &mut self,
        storage: &S,
        labels: Vec<StagedLabels>,
    ) -> Result<Vec<WriteOp>, LiteError> {
        let mut rows = NodeLabelRows::default();
        for change in &labels {
            rows.change(
                storage,
                &change.collection,
                &change.node,
                &change.labels,
                change.set,
            )
            .await?;
        }
        self.labels = labels;
        rows.into_writes()
    }

    /// Check that every staged change applies to the live CSR. The unit
    /// runs this before its durable handoff, under its edge gates.
    pub(super) fn check(&self) -> Result<(), LiteError> {
        let labeled: Vec<(&str, &str)> = self
            .labels
            .iter()
            .filter(|change| change.set)
            .map(|change| (change.collection.as_str(), change.node.as_str()))
            .collect();
        let live = self.csr.lock_or_recover();
        check_csr_growth(&live, &self.passes, &labeled)?;
        check_label_names(&live, &self.labels)
    }

    /// Apply every staged change to the live CSR, in staging order,
    /// forking via CoW when pinned and publishing the updated `CsrPublished`
    /// snapshot. Every change applies. Returns the first refusal.
    fn apply_all(&self, notes: &mut PublishNotes) -> Option<LiteError> {
        let mut touched_set: HashSet<&str> = HashSet::new();
        for staged in &self.passes {
            touched_set.insert(staged.collection.as_str());
        }
        for change in &self.labels {
            touched_set.insert(change.collection.as_str());
        }
        let touched: Vec<&str> = touched_set.into_iter().collect();
        with_csr_write(
            &self.csr,
            &self.csr_published,
            notes,
            Some(&touched),
            |map, deferred| {
                let mut tracker = self.csr_state.lock_or_recover();
                let mut first_error: Option<LiteError> = None;
                for staged in &self.passes {
                    let existing = map.get(&staged.collection);
                    if staged.pass == CsrPass::Remove && existing.is_none() {
                        continue;
                    }
                    let mut mem = match existing {
                        Some(idx) if tracker.has_collection(&staged.collection) => {
                            let _ = idx;
                            tracker.collection_mem_bytes(&staged.collection)
                        }
                        Some(idx) => idx.estimated_memory_bytes(),
                        None => 8,
                    };
                    let slot = map
                        .entry(staged.collection.clone())
                        .or_insert_with(|| Arc::new(CsrIndex::new(self.memory.clone())));
                    match cow_csr_mut_replaced(slot, &self.memory) {
                        Ok((csr, replaced)) => {
                            if let Some(old) = replaced {
                                deferred.push(old);
                            }
                            if let Err(error) = tracked_apply_pass(csr, &mut mem, staged) {
                                first_error.get_or_insert(error);
                            }
                            tracker.record_mutation(&staged.collection, mem);
                        }
                        Err(error) => {
                            first_error.get_or_insert(error);
                        }
                    }
                }
                for change in &self.labels {
                    if !change.set && !map.contains_key(&change.collection) {
                        continue;
                    }
                    let existing = map.get(&change.collection);
                    let mut mem = match existing {
                        Some(idx) if tracker.has_collection(&change.collection) => {
                            let _ = idx;
                            tracker.collection_mem_bytes(&change.collection)
                        }
                        Some(idx) => idx.estimated_memory_bytes(),
                        None => 8,
                    };
                    let slot = map
                        .entry(change.collection.clone())
                        .or_insert_with(|| Arc::new(CsrIndex::new(self.memory.clone())));
                    match cow_csr_mut_replaced(slot, &self.memory) {
                        Ok((csr, replaced)) => {
                            if let Some(old) = replaced {
                                deferred.push(old);
                            }
                            if let Err(error) = tracked_apply_labels(csr, &mut mem, change) {
                                first_error.get_or_insert(error);
                            }
                            tracker.record_mutation(&change.collection, mem);
                        }
                        Err(error) => {
                            first_error.get_or_insert(error);
                        }
                    }
                }
                first_error
            },
        )
    }

    /// Apply every staged change to the live CSR once the batch is durable.
    ///
    /// A refusal leaves the live CSR behind the batch. The first refusal
    /// fences source commits after the gate: the database takes no write
    /// until it reopens. The edge gates and reservations drop after the gate.
    fn expose_all(self) -> PublishNotes {
        let mut notes = PublishNotes::new();
        if let Some(error) = self.apply_all(&mut notes) {
            let fts = Arc::clone(&self.fts);
            notes.after_gate(move || {
                let detail = format!(
                    "the graph index refused a committed edge or node label write: {error}. Reopen the database before writing"
                );
                tracing::error!(%detail, "fenced source commits after a graph index refusal");
                fts.commits.fence(detail);
            });
        }
        notes.defer_drop(self);
        notes
    }
}

impl PreparedSourcePublication for PendingPasses {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.expose_all()
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

impl SourceCommitFinalizer for PendingPasses {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        (*self).expose_all()
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

/// Check that the node label names `labels` add fit the label bitset of
/// each live CSR.
///
/// A CSR interns each distinct node label name once and keeps it. A name
/// past the bitset is not stored, so the check refuses it before its
/// source row commits.
fn check_label_names(
    live: &HashMap<String, Arc<CsrIndex>>,
    labels: &[StagedLabels],
) -> Result<(), LiteError> {
    let mut added: HashMap<&str, HashSet<&str>> = HashMap::new();
    for change in labels.iter().filter(|change| change.set) {
        let csr = live.get(&change.collection);
        let names = added.entry(change.collection.as_str()).or_default();
        for label in &change.labels {
            if !csr.is_some_and(|csr| csr.has_node_label_name(label)) {
                names.insert(label.as_str());
            }
        }
    }
    for (collection, names) in added {
        let held = live
            .get(collection)
            .map_or(0, |c| c.node_label_name_count());
        if held.saturating_add(names.len()) > MAX_NODE_LABEL_NAMES {
            return Err(LiteError::ProgramLimitExceeded {
                detail: format!(
                    "graph collection '{collection}' holds {held} distinct node labels and the write adds {}, over {MAX_NODE_LABEL_NAMES}. Reuse an existing label",
                    names.len()
                ),
            });
        }
    }
    Ok(())
}
