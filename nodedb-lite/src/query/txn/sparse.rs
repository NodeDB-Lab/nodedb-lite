// SPDX-License-Identifier: Apache-2.0

//! The public sparse writes of a transaction block.
//!
//! A statement stages each write into the block with the document-write
//! mark of its collection. The later statement wins:
//! - A document write of the same document staged after the public write
//!   drops the public write at COMMIT. The document's derived entries
//!   replace it.
//! - A public write staged after the document write stays. Its source row
//!   commits after the derived changes in the batch, and the live indexes
//!   take it after the derived changes publish, so it replaces them.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::engine::crdt::engine::touch_mark;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::mutation::{PreparedSparseMutation, SparseStep};
use crate::engine::strict::prepared::StrictCandidate;
use crate::error::LiteError;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::AnyPublication;

#[cfg(feature = "columnar")]
use super::block::StagedColumnar;
use super::block::{BlockState, TxnBlock};

/// One public sparse write of a block, with the document-write mark of its
/// collection when it staged.
///
/// The mark is the touch mark of the CRDT candidates for a schemaless
/// collection, and the number of staged row changes for a strict or
/// columnar collection.
#[derive(Clone)]
pub(crate) struct StagedSparse {
    pub(crate) step: SparseStep,
    mark: u64,
}

/// Stage `step` into `block` under `permit`. Returns whether the index
/// holds the document before the step, after the block's earlier sparse
/// writes and truncates. The block's own document writes are not counted.
///
/// Fails with `ProgramLimitExceeded` for a collection or document id over
/// the key length limit. A refusal stages nothing.
pub(crate) async fn stage<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    block: &TxnBlock,
    step: SparseStep,
) -> Result<bool, LiteError> {
    step.check()?;
    let mut state = block.state()?;
    state.begin_write(engine, permit).await?;
    let held = match state
        .sparse
        .iter()
        .rev()
        .find(|staged| staged.step.same_entry(&step))
    {
        Some(staged) => staged.step.inserts(),
        None if state.truncates.contains_key(step.collection()) => false,
        None => step.held_live(&engine.sparse_state),
    };
    let mark = document_mark(engine, &state, step.collection())?;
    state.sparse.push(StagedSparse { step, mark });
    Ok(held)
}

/// The document-write mark of `collection` in `state`.
fn document_mark<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    state: &BlockState,
    collection: &str,
) -> Result<u64, LiteError> {
    let count = |count: usize| u64::try_from(count).unwrap_or(u64::MAX);
    if engine.strict.schema(collection).is_some() {
        return Ok(state
            .strict
            .get(collection)
            .map_or(0, |candidate| count(candidate.change_count())));
    }
    #[cfg(feature = "columnar")]
    if engine.columnar.schema(collection)?.is_some() {
        return Ok(state
            .columnar
            .get(collection)
            .map_or(0, |staged| count(staged.prepared.effects().len())));
    }
    Ok(touch_mark())
}

/// The block's document candidates a COMMIT checks staged sparse writes
/// against.
pub(crate) struct DocumentCandidates<'a> {
    pub(crate) history: &'a HistoryWrite,
    pub(crate) strict: &'a BTreeMap<String, StrictCandidate>,
    #[cfg(feature = "columnar")]
    pub(crate) columnar: &'a BTreeMap<String, StagedColumnar>,
}

/// The steps of `staged` that no later document write of the same
/// document replaces, in statement order.
pub(crate) fn later_than_documents<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    staged: Vec<StagedSparse>,
    documents: &DocumentCandidates<'_>,
) -> Result<Vec<SparseStep>, LiteError> {
    let mut kept = Vec::with_capacity(staged.len());
    for StagedSparse { step, mark } in staged {
        if !written_after(engine, &step, mark, documents)? {
            kept.push(step);
        }
    }
    Ok(kept)
}

/// Whether a document write staged after `mark` wrote the document of `step`.
fn written_after<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    step: &SparseStep,
    mark: u64,
    documents: &DocumentCandidates<'_>,
) -> Result<bool, LiteError> {
    let collection = step.collection();
    let from = usize::try_from(mark).unwrap_or(usize::MAX);
    if engine.strict.schema(collection).is_some() {
        return Ok(documents
            .strict
            .get(collection)
            .is_some_and(|candidate| candidate.changed_from(from, step.doc_id())));
    }
    #[cfg(feature = "columnar")]
    if engine.columnar.schema(collection)?.is_some() {
        return Ok(documents.columnar.get(collection).is_some_and(|staged| {
            staged.prepared.effects().iter().skip(from).any(|effect| {
                crate::engine::columnar::store::storage_id_for_encoded_key(&effect.encoded_key)
                    == step.doc_id()
            })
        }));
    }
    Ok(documents
        .history
        .touched_after(collection, step.doc_id(), mark))
}

/// Join `steps`, the block's kept sparse writes, to `merged`, stamped
/// `ordinal`.
///
/// Call it after every other source joins. The source rows commit after
/// every derived change of the batch, and the live indexes take them after
/// those changes publish.
pub(crate) fn join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    merged: &mut OwnedSourceCommit<S, Vec<AnyPublication>>,
    ordinal: i64,
    steps: Vec<SparseStep>,
) -> Result<(), LiteError> {
    let mut mutation = PreparedSparseMutation::new(Arc::clone(&engine.sparse_state), ordinal);
    for step in steps {
        mutation.stage_committed(step)?;
    }
    let writes = mutation.take_writes()?;
    match merged.derived.last_mut() {
        Some(derived) => derived.append_writes(writes),
        None => merged.writes.extend(writes),
    }
    merged.chain_finalizer(Box::new(mutation));
    Ok(())
}
