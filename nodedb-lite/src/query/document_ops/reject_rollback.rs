// SPDX-License-Identifier: Apache-2.0
//! Commit the row change for a local delta that Origin rejected.
//!
//! The change is staged in a private fork. The fork, the row's history version
//! and its derived index entries commit in one storage batch. The live
//! document changes only after that commit. The rejected delta then leaves
//! the pending queue. A failed commit leaves Loro, history and the queue
//! unchanged, and returns its error.

#[cfg(not(target_arch = "wasm32"))]
use loro::LoroValue;

#[cfg(not(target_arch = "wasm32"))]
use crate::engine::crdt::engine::CrdtUnitWrite;
#[cfg(not(target_arch = "wasm32"))]
use crate::engine::crdt::{RejectDecision, RejectRowChange};
use crate::engine::document::history::ops::{versioned_get_as_of, versioned_get_current};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
#[cfg(feature = "graph")]
use crate::nodedb::graph_edges::remote_edge_prior;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::remote_intervals::RowIntervals;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Roll back the row of rejected pending delta `mutation_id`, then retire it.
///
/// The row returns to its state before the delta. In a bitemporal collection
/// a restored row gains a live version equal to that state. That version
/// takes the interval of the row's history version before the delta. A
/// rejected interval-only delta keeps the body and restores that interval.
/// A row absent before the delta gains a tombstone. Returns `false` when no
/// pending delta has the id.
pub(crate) async fn roll_back_rejected<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    mutation_id: u64,
) -> Result<bool, LiteError> {
    let Some(rejected) = pending_target(engine, mutation_id)? else {
        return Ok(false);
    };
    let collection = rejected.collection.as_str();
    let document_id = rejected.document_id.as_str();
    // The edge gate of an `__edges__` collection holds until the batch resolves.
    #[cfg(feature = "graph")]
    let edges = engine.edge_unit_handles();
    #[cfg(feature = "graph")]
    let edge_gate = edges.remote_edge_gate(collection).await;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    #[cfg(feature = "graph")]
    let prior_edge = {
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        remote_edge_prior(&crdt, collection, document_id)
    };
    let (staged, remote_base_interval) =
        stage_reject_or_refold(engine, &mut history, collection, document_id, mutation_id)?;
    if !staged {
        return Ok(false);
    }
    // The CSR takes the restored edge as the batch's last publication step.
    #[cfg(feature = "graph")]
    let (refresh, outcome) = edges.remote_edge_publication(
        edges.remote_edge_row(collection, document_id, prior_edge),
        edge_gate,
    );
    #[cfg(feature = "graph")]
    {
        if history.keeps_history() {
            let restored = match remote_base_interval {
                Some(interval) => RowIntervals::from([(document_id.to_owned(), interval)]),
                None => prior_interval(&*engine.storage, &rejected).await?,
            };
            history
                .record_remote_then(engine, collection, &restored, refresh)
                .await?;
        } else {
            history.record_then(engine, collection, refresh).await?;
        }
    }
    #[cfg(not(feature = "graph"))]
    {
        let noop: Box<dyn crate::query::document_ops::source_commit::SourceCommitFinalizer> =
            Box::new(NoopFinalizer);
        if history.keeps_history() {
            let restored = match remote_base_interval {
                Some(interval) => RowIntervals::from([(document_id.to_owned(), interval)]),
                None => prior_interval(&*engine.storage, &rejected).await?,
            };
            history
                .record_remote_then(engine, collection, &restored, noop)
                .await?;
        } else {
            history.record_then(engine, collection, noop).await?;
        }
    }
    retire(engine, mutation_id)?;
    #[cfg(feature = "graph")]
    outcome.into_result()?;
    Ok(true)
}

/// Stage the rollback of `mutation_id`: when a newer remote base exists for
/// `(collection, document_id)`, refold all remaining pending deltas onto it;
/// otherwise fall back to `reject_local`.
fn stage_reject_or_refold<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    history: &mut HistoryWrite,
    collection: &str,
    document_id: &str,
    mutation_id: u64,
) -> Result<(bool, Option<(i64, i64)>), LiteError> {
    let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    let Some(base) = crdt.pending_remote_base(collection, document_id).cloned() else {
        return Ok((
            history.reject_local(&mut crdt, collection, mutation_id)?,
            None,
        ));
    };
    let remaining: Vec<_> = crdt
        .pending_for_row(collection, document_id)
        .into_iter()
        .filter(|d| d.mutation_id != mutation_id)
        .collect();
    let current_local = crdt.read_document(collection, document_id);
    let target_owned = crate::engine::crdt::engine::fold_pending_onto_base(
        base.fields,
        current_local.as_ref(),
        &remaining,
        collection,
        document_id,
    )?;
    let interval = remaining
        .iter()
        .rev()
        .find_map(|d| {
            d.valid_from_ms
                .map(|from| (from, d.valid_until_ms.unwrap_or(i64::MAX)))
        })
        .unwrap_or(base.valid_interval);
    let target_refs: Option<Vec<(&str, loro::LoroValue)>> = target_owned
        .as_ref()
        .map(|fs| fs.iter().map(|(k, v)| (k.as_str(), v.clone())).collect());
    let write = match &target_refs {
        Some(refs) => crate::engine::crdt::engine::CrdtUnitWrite::Upsert(refs),
        None => crate::engine::crdt::engine::CrdtUnitWrite::Delete,
    };
    history.apply_remote(&mut crdt, collection, &[(document_id, write)])?;
    Ok((true, Some(interval)))
}

/// The row a rejected pending delta wrote, and the history version it
/// recorded.
struct RejectedTarget {
    collection: String,
    document_id: String,
    history_ordinal: Option<i64>,
}

/// The interval the rolled-back row of `rejected` takes, keyed by its id.
///
/// It is the interval of the row's history version just before the delta.
/// A delta that recorded no history version names no such version, so the
/// row keeps its current interval. A row with no prior live version is
/// valid for all time, as a new row is.
async fn prior_interval<S: StorageEngine>(
    storage: &S,
    rejected: &RejectedTarget,
) -> Result<RowIntervals, LiteError> {
    let RejectedTarget {
        collection,
        document_id,
        history_ordinal,
    } = rejected;
    let prior = match history_ordinal {
        Some(ordinal) => {
            versioned_get_as_of(
                storage,
                collection,
                document_id,
                ordinal.saturating_sub(1),
                None,
            )
            .await?
        }
        None => versioned_get_current(storage, collection, document_id).await?,
    };
    let interval = prior.map_or((i64::MIN, i64::MAX), |version| {
        (version.valid_from_ms, version.valid_until_ms)
    });
    Ok(RowIntervals::from([(document_id.clone(), interval)]))
}

/// The row's current interval, keyed by its id. A row with no live version
/// is valid for all time.
#[cfg(not(target_arch = "wasm32"))]
async fn current_interval<S: StorageEngine>(
    storage: &S,
    collection: &str,
    document_id: &str,
) -> Result<RowIntervals, LiteError> {
    let interval = versioned_get_current(storage, collection, document_id)
        .await?
        .map_or((i64::MIN, i64::MAX), |version| {
            (version.valid_from_ms, version.valid_until_ms)
        });
    Ok(RowIntervals::from([(document_id.to_owned(), interval)]))
}

/// Apply the row change of a policy decision for rejected delta `mutation_id`.
///
/// A rollback runs as [`roll_back_rejected`] does. A rename sets the one
/// field and keeps every other field. The delta retires when the decision
/// says so.
#[cfg(not(target_arch = "wasm32"))]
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
            let (collection, document_id) = (&decision.collection, &decision.document_id);
            let fields = [(field.as_str(), LoroValue::String(value.clone().into()))];
            // The edge gate of an `__edges__` collection holds until the batch resolves.
            #[cfg(feature = "graph")]
            let edges = engine.edge_unit_handles();
            #[cfg(feature = "graph")]
            let edge_gate = edges.remote_edge_gate(collection).await;
            let mut history = HistoryWrite::begin(engine, permit, collection).await?;
            #[cfg(feature = "graph")]
            let prior_edge = {
                let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                let prior_edge = remote_edge_prior(&crdt, collection, document_id);
                history.apply_remote(
                    &mut crdt,
                    collection,
                    &[(document_id.as_str(), CrdtUnitWrite::SetFields(&fields))],
                )?;
                prior_edge
            };
            #[cfg(not(feature = "graph"))]
            {
                let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                history.apply_remote(
                    &mut crdt,
                    collection,
                    &[(document_id.as_str(), CrdtUnitWrite::SetFields(&fields))],
                )?;
            }
            // The CSR takes the renamed edge as the batch's last publication step.
            #[cfg(feature = "graph")]
            let (refresh, outcome) = edges.remote_edge_publication(
                edges.remote_edge_row(collection, document_id, prior_edge),
                edge_gate,
            );
            // A rename changes one field and keeps the row's interval.
            #[cfg(feature = "graph")]
            if history.keeps_history() {
                let kept = current_interval(&*engine.storage, collection, document_id).await?;
                history
                    .record_remote_then(engine, collection, &kept, refresh)
                    .await?;
            } else {
                history.record_then(engine, collection, refresh).await?;
            }
            #[cfg(not(feature = "graph"))]
            {
                let noop: Box<
                    dyn crate::query::document_ops::source_commit::SourceCommitFinalizer,
                > = Box::new(NoopFinalizer);
                if history.keeps_history() {
                    let kept = current_interval(&*engine.storage, collection, document_id).await?;
                    history
                        .record_remote_then(engine, collection, &kept, noop)
                        .await?;
                } else {
                    history.record_then(engine, collection, noop).await?;
                }
            }
            if decision.retire {
                retire(engine, mutation_id)?;
            }
            #[cfg(feature = "graph")]
            return outcome.into_result();
            #[cfg(not(feature = "graph"))]
            return Ok(());
        }
    }
    if decision.retire {
        retire(engine, mutation_id)?;
    }
    Ok(())
}

fn pending_target<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    mutation_id: u64,
) -> Result<Option<RejectedTarget>, LiteError> {
    let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    Ok(crdt
        .pending_deltas()
        .iter()
        .find(|delta| delta.mutation_id == mutation_id)
        .map(|delta| RejectedTarget {
            collection: delta.collection.clone(),
            document_id: delta.document_id.clone(),
            history_ordinal: delta.history_ordinal,
        }))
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

#[cfg(not(feature = "graph"))]
struct NoopFinalizer;

#[cfg(not(feature = "graph"))]
impl crate::query::document_ops::source_commit::SourceCommitFinalizer for NoopFinalizer {
    fn expose(
        self: Box<Self>,
        _commit: crate::storage::publish_hook::CommitId,
    ) -> crate::storage::publish_notes::PublishNotes {
        crate::storage::publish_notes::PublishNotes::new()
    }
    fn abandon(self: Box<Self>) {}
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}
