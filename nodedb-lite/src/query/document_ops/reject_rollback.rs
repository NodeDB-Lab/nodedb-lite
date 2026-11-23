// SPDX-License-Identifier: Apache-2.0
//! Commit the row change for a local delta that Origin rejected.
//!
//! The change is staged in a private fork. The fork, the row's history version
//! and its derived index entries commit in one storage batch. The live
//! document changes only after that commit. The rejected delta then leaves
//! the pending queue. A failed commit leaves Loro, history and the queue
//! unchanged, and returns its error.

use loro::LoroValue;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::crdt::{RejectDecision, RejectRowChange};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Roll back the row of rejected pending delta `mutation_id`, then retire it.
///
/// The row returns to its state before the delta. In a bitemporal collection
/// a restored row gains a live version equal to that state. A row absent
/// before the delta gains a tombstone. Returns `false` when no pending delta
/// has the id.
pub(crate) async fn roll_back_rejected<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    mutation_id: u64,
) -> Result<bool, LiteError> {
    let Some(collection) = pending_collection(engine, mutation_id)? else {
        return Ok(false);
    };
    let mut history = HistoryWrite::begin(engine, permit, &collection).await?;
    let staged = {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        history.reject_local(&mut crdt, &collection, mutation_id)?
    };
    if !staged {
        return Ok(false);
    }
    history
        .record(engine, &collection, std::iter::empty::<&str>())
        .await?;
    retire(engine, mutation_id)?;
    Ok(true)
}

/// Apply the row change of a policy decision for rejected delta `mutation_id`.
///
/// A rollback runs as [`roll_back_rejected`] does. A rename sets the one
/// field and keeps every other field. The delta retires when the decision
/// says so.
pub(crate) async fn apply_reject_decision<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    mutation_id: u64,
    decision: &RejectDecision,
) -> Result<(), LiteError> {
    match &decision.change {
        RejectRowChange::Keep => {}
        RejectRowChange::Rollback => {
            roll_back_rejected(engine, permit, mutation_id).await?;
        }
        RejectRowChange::Rename { field, value } => {
            let fields = [(field.as_str(), LoroValue::String(value.clone().into()))];
            let mut history = HistoryWrite::begin(engine, permit, &decision.collection).await?;
            {
                let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                history.apply_remote(
                    &mut crdt,
                    &decision.collection,
                    &[(
                        decision.document_id.as_str(),
                        CrdtUnitWrite::SetFields(&fields),
                    )],
                )?;
            }
            history
                .record(
                    engine,
                    &decision.collection,
                    [decision.document_id.as_str()],
                )
                .await?;
        }
    }
    if decision.retire {
        retire(engine, mutation_id)?;
    }
    Ok(())
}

fn pending_collection<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    mutation_id: u64,
) -> Result<Option<String>, LiteError> {
    let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    Ok(crdt
        .pending_deltas()
        .iter()
        .find(|delta| delta.mutation_id == mutation_id)
        .map(|delta| delta.collection.clone()))
}

/// Remove the rejected delta from the pending queue after its row change commits.
fn retire<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    mutation_id: u64,
) -> Result<(), LiteError> {
    engine
        .crdt
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .drop_pending(mutation_id);
    Ok(())
}
