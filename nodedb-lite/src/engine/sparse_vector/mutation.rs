// SPDX-License-Identifier: Apache-2.0

//! The public sparse writes of a source unit, held until its durable commit.
//!
//! A unit stages each write here under its write admission. Staging checks
//! the write against the live indexes and builds its source row. The live
//! indexes take the writes only after the batch commits, so a reader
//! outside the unit never sees an uncommitted entry. An absent or unknown
//! batch drops them, and the live indexes stay as they were.
//!
//! Applying a committed write cannot be refused: an insert replaces the
//! entry of its document, and a delete removes it. So no committed write
//! leaves the live indexes behind the source rows.
//!
//! Inside a transaction block each write stages into the block and applies
//! at COMMIT, after the block's truncates and derived changes. The later
//! statement wins: a document write staged after a public write of the
//! same document drops that public write at COMMIT.

use std::collections::VecDeque;
use std::sync::Arc;

/// Steps applied per lock hold outside the reader gate.
const SPARSE_APPLY_CHUNK: usize = 64;

use nodedb_types::SparseVector;

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::storage::engine::WriteOp;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::key::SparseIndexKey;
use super::state::SparseVectorState;
use super::{source, trust};

/// One public write: `vector` replaces the entry of `doc_id` in index
/// `key`. `None` removes the entry.
#[derive(Clone)]
pub(crate) struct SparseStep {
    key: SparseIndexKey,
    doc_id: String,
    vector: Option<SparseVector>,
}

impl SparseStep {
    /// A step that indexes `vector` for `doc_id` in `collection.field`.
    pub(crate) fn insert(
        collection: &str,
        field: &str,
        doc_id: &str,
        vector: SparseVector,
    ) -> Self {
        Self {
            key: SparseIndexKey::new(collection, field),
            doc_id: doc_id.to_owned(),
            vector: Some(vector),
        }
    }

    /// A step that removes the entry of `doc_id` in `collection.field`.
    pub(crate) fn delete(collection: &str, field: &str, doc_id: &str) -> Self {
        Self {
            key: SparseIndexKey::new(collection, field),
            doc_id: doc_id.to_owned(),
            vector: None,
        }
    }

    /// The collection the step writes.
    pub(crate) fn collection(&self) -> &str {
        self.key.collection()
    }

    /// Refuse a step whose collection or document id is over the key
    /// length limit, with `ProgramLimitExceeded`.
    pub(crate) fn check(&self) -> Result<(), LiteError> {
        source::source_key(&self.key, &self.doc_id).map(drop)
    }

    /// The document the step writes.
    pub(crate) fn doc_id(&self) -> &str {
        &self.doc_id
    }

    /// Whether `other` writes the same entry as this step.
    pub(crate) fn same_entry(&self, other: &SparseStep) -> bool {
        self.key == other.key && self.doc_id == other.doc_id
    }

    /// Whether the step leaves the entry indexed.
    pub(crate) fn inserts(&self) -> bool {
        self.vector.is_some()
    }

    /// Whether the live index of `state` holds the entry the step writes.
    pub(crate) fn held_live(&self, state: &SparseVectorState) -> bool {
        state
            .manager
            .lock_or_recover()
            .holds(&self.key, &self.doc_id)
    }
}

/// The staged public writes of one unit, with the source rows of its batch.
pub(crate) struct PreparedSparseMutation {
    state: Arc<SparseVectorState>,
    /// The system-time ordinal every source row stores.
    ordinal: i64,
    steps: VecDeque<SparseStep>,
    writes: Vec<WriteOp>,
}

impl PreparedSparseMutation {
    /// An empty unit whose rows store `ordinal`. The caller draws it under
    /// the write admission it holds until the commit resolves.
    pub(crate) fn new(state: Arc<SparseVectorState>, ordinal: i64) -> Self {
        Self {
            state,
            ordinal,
            steps: VecDeque::new(),
            writes: Vec::new(),
        }
    }

    /// Whether the unit changes nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    /// Stage `step` after every step staged before. Returns whether the
    /// index holds the document before `step`.
    ///
    /// A delete of a document the index does not hold stages nothing.
    /// Fails with `ProgramLimitExceeded` for a collection or document id
    /// over the key length limit. A refusal stages nothing.
    pub(crate) fn stage(&mut self, step: SparseStep) -> Result<bool, LiteError> {
        let held = self.holds(&step.key, &step.doc_id);
        if step.vector.is_none() && !held {
            return Ok(false);
        }
        self.stage_committed(step)?;
        Ok(held)
    }

    /// Stage `step`, a write of a committing block, after every step staged
    /// before. A delete stages its row even when the live index does not
    /// hold the document, since a document write of the same batch can add
    /// the entry it removes.
    pub(crate) fn stage_committed(&mut self, step: SparseStep) -> Result<(), LiteError> {
        let write = source::put_op(&step.key, &step.doc_id, step.vector.as_ref(), self.ordinal)?;
        self.writes.push(write);
        self.steps.push_back(step);
        Ok(())
    }

    /// Whether index `key` holds `doc_id` after the staged steps.
    ///
    /// The unit holds its write admission from `new` until the commit
    /// resolves, so the live indexes do not change between stage calls.
    fn holds(&self, key: &SparseIndexKey, doc_id: &str) -> bool {
        match self
            .steps
            .iter()
            .rev()
            .find(|step| &step.key == key && step.doc_id == doc_id)
        {
            Some(step) => step.vector.is_some(),
            None => self.state.manager.lock_or_recover().holds(key, doc_id),
        }
    }

    /// The source row writes of the unit's batch, with the incomplete
    /// checkpoint state when the unit changes anything.
    pub(crate) fn take_writes(&mut self) -> Result<Vec<WriteOp>, LiteError> {
        let mut writes = std::mem::take(&mut self.writes);
        if !self.is_empty() {
            writes.push(trust::incomplete_op()?);
        }
        Ok(writes)
    }

    fn apply_chunks(&mut self) {
        while self.apply_chunk(SPARSE_APPLY_CHUNK) {}
    }

    fn apply_chunk(&mut self, limit: usize) -> bool {
        if self.steps.is_empty() || limit == 0 {
            return false;
        }
        let mut manager = self.state.manager.lock_or_recover();
        let mut applied = 0;
        while applied < limit {
            if self
                .steps
                .front()
                .is_some_and(|step| manager.is_clearing(step.collection()))
            {
                return false;
            }
            let Some(step) = self.steps.pop_front() else {
                break;
            };
            manager.apply_public_at(&step.key, &step.doc_id, step.vector.as_ref(), self.ordinal);
            applied += 1;
        }
        !self.steps.is_empty()
    }

    /// Apply every remaining staged step to the live indexes, in staging order.
    fn apply_steps(mut self) {
        let mut manager = self.state.manager.lock_or_recover();
        while let Some(step) = self.steps.pop_front() {
            manager.apply_public_at(&step.key, &step.doc_id, step.vector.as_ref(), self.ordinal);
        }
    }
}

impl PreparedSourcePublication for PreparedSparseMutation {
    fn apply(&mut self, _commit: CommitId) {
        self.apply_chunks();
    }

    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.apply_steps();
        PublishNotes::new()
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

impl SourceCommitFinalizer for PreparedSparseMutation {
    fn apply(&mut self, _commit: CommitId) {
        self.apply_chunks();
    }

    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        self.apply_steps();
        PublishNotes::new()
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::publish_hook::UNNUMBERED_COMMIT;

    fn vector(entries: &[(u32, f32)]) -> SparseVector {
        SparseVector::from_entries(entries.to_vec()).unwrap()
    }

    #[test]
    fn staged_steps_change_nothing_until_published() {
        let state = Arc::new(SparseVectorState::new());
        let mut unit = PreparedSparseMutation::new(Arc::clone(&state), 7);
        assert!(
            !unit
                .stage(SparseStep::insert("c", "f", "a", vector(&[(1, 2.0)])))
                .unwrap()
        );
        assert!(unit.stage(SparseStep::delete("c", "f", "a")).unwrap());
        assert!(!unit.stage(SparseStep::delete("c", "f", "a")).unwrap());
        assert!(
            !unit
                .stage(SparseStep::insert("c", "f", "b", vector(&[(1, 3.0)])))
                .unwrap()
        );
        let writes = unit.take_writes().unwrap();
        assert_eq!(writes.len(), 4);
        let query = vector(&[(1, 1.0)]);
        assert!(
            state
                .manager
                .lock_or_recover()
                .search("c", "f", &query, 10)
                .is_empty()
        );
        PreparedSourcePublication::expose(unit, UNNUMBERED_COMMIT).handle();
        let hits = state.manager.lock_or_recover().search("c", "f", &query, 10);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].doc_id, "b");
    }

    #[test]
    fn an_aborted_unit_leaves_the_index_unchanged() {
        let state = Arc::new(SparseVectorState::new());
        let mut unit = PreparedSparseMutation::new(Arc::clone(&state), 7);
        unit.stage(SparseStep::insert("c", "f", "a", vector(&[(1, 2.0)])))
            .unwrap();
        let error = PreparedSourcePublication::abort(
            unit,
            LiteError::Storage {
                detail: "refused".into(),
            },
        );
        assert!(matches!(error, LiteError::Storage { .. }));
        let manager = state.manager.lock_or_recover();
        assert!(!manager.holds(&SparseIndexKey::new("c", "f"), "a"));
        assert!(!manager.has_sources());
    }
}
