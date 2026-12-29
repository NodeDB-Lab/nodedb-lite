// SPDX-License-Identifier: Apache-2.0
//! CRDT write, policy-set, and delta-apply handlers.

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{ValidTimeBounds, ValidTimeChange};
use nodedb_types::result::QueryResult;

use crate::engine::document::history::ops::versioned_get_current;
use crate::error::LiteError;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::remote_intervals::RowIntervals;
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The interval the peer's write gives the new version of `document_id`.
///
/// Each bound the change leaves unnamed keeps the row's current version's
/// bound. A row with no current version is valid for all time there. An
/// empty interval is refused.
async fn peer_interval<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    valid_time: ValidTimeChange,
) -> Result<RowIntervals, LiteError> {
    let prior = versioned_get_current(&*engine.storage, collection, document_id)
        .await?
        .map_or(ValidTimeBounds::ALL_TIME, |version| {
            ValidTimeBounds::from((version.valid_from_ms, version.valid_until_ms))
        });
    let bounds = valid_time
        .apply_to(prior)
        .map_err(|error| LiteError::DataException {
            detail: format!("CRDT apply of '{collection}'/'{document_id}': {error}"),
        })?;
    Ok(RowIntervals::from([(
        document_id.to_owned(),
        (bounds.from_ms, bounds.until_ms),
    )]))
}

/// One peer delta a CRDT apply stages.
#[derive(Debug, Clone, Copy)]
pub struct PeerDelta<'a> {
    pub collection: &'a str,
    /// The row the delta writes.
    pub document_id: &'a str,
    /// The Loro delta bytes.
    pub delta: &'a [u8],
    pub mutation_id: u64,
    /// The valid-time change the peer's write names. A bound it leaves
    /// unnamed keeps the row's stored bound. A new row takes all time there.
    pub valid_time: ValidTimeChange,
}

/// Apply a remote CRDT delta from another peer into `collection`'s document.
///
/// Stages the raw Loro delta bytes, commits them with the history versions
/// and text entries of the rows they changed, then acknowledges the mutation.
/// The row's history version takes the interval the peer's write names. An
/// import failure rejects the mutation. A failed commit leaves the live
/// document unchanged and returns its error.
pub async fn handle_apply<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    delta: PeerDelta<'_>,
) -> Result<QueryResult, LiteError> {
    handle_apply_coordinated(engine, None, delta).await
}

pub(crate) async fn handle_apply_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    delta: PeerDelta<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_apply_admitted(engine, permit, delta).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = handle_apply_admitted(engine, guard.permit(), delta).await;
    guard.finish(result)
}

pub(crate) async fn handle_apply_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    peer: PeerDelta<'_>,
) -> Result<QueryResult, LiteError> {
    let PeerDelta {
        collection,
        document_id,
        delta,
        mutation_id,
        valid_time,
    } = peer;
    // The delta is staged in a private fork. The fork, its history versions
    // and its text entries commit in one storage batch, as a local write does.
    // Nothing is staged back to the peer. The edge gate of an `__edges__`
    // collection holds until the batch resolves.
    #[cfg(feature = "graph")]
    let edges = engine.edge_unit_handles();
    #[cfg(feature = "graph")]
    let edge_gate = edges.remote_edge_gate(collection).await;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    let named = if history.keeps_history() {
        peer_interval(engine, collection, document_id, valid_time).await?
    } else {
        RowIntervals::new()
    };
    let result = {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        history.import_remote(&mut crdt, collection, delta)
    };

    match result {
        // The admission is already logged when it contributed nothing; the
        // delta is still acknowledged, since a fully-trimmed import is a
        // successful (idempotent) apply, not a failure to replicate.
        Ok(changed) => {
            // The CSR takes the imported edges as the batch's last publication step.
            let changed: BTreeSet<String> = changed.into_iter().collect();
            #[cfg(feature = "graph")]
            {
                let (refresh, outcome) = edges.remote_edge_publication(
                    edges.remote_edge_delta(collection, &changed),
                    edge_gate,
                );
                history
                    .record_remote_then(engine, collection, &named, refresh)
                    .await?;
                let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                crdt.acknowledge(mutation_id);
                drop(crdt);
                outcome.into_result()?;
            }
            #[cfg(not(feature = "graph"))]
            {
                let _ = changed;
                history
                    .record_remote_then(engine, collection, &named, Box::new(NoopFinalizer))
                    .await?;
                let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
                crdt.acknowledge(mutation_id);
            }
            Ok(QueryResult {
                columns: vec![],
                rows: vec![],
                rows_affected: 1,
                command: None,
            })
        }
        Err(import_err) => {
            // The import staged nothing. Its guards are released before the
            // rollback takes its own.
            drop(history);
            #[cfg(feature = "graph")]
            drop(edge_gate);
            crate::query::document_ops::reject_rollback::roll_back_rejected(
                engine,
                permit,
                mutation_id,
            )
            .await?;
            Err(import_err)
        }
    }
}

/// Import a per-collection Loro snapshot (durable RESTORE re-issue path).
///
/// The snapshot is merged into the target collection's own document. Loro's
/// import is monotonic, idempotent and commutative, so a re-issued snapshot
/// converges with whatever that document already holds.
///
/// The import stages in a private candidate. It commits with the history
/// versions and derived entries of the rows it changed, and the live
/// document changes only after that commit. A failed commit leaves the
/// document unchanged.
pub async fn handle_import_snapshot<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    bytes: &[u8],
) -> Result<QueryResult, LiteError> {
    handle_import_snapshot_coordinated(engine, None, collection, bytes).await
}

pub(crate) async fn handle_import_snapshot_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    bytes: &[u8],
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_import_snapshot_admitted(engine, permit, collection, bytes).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = handle_import_snapshot_admitted(engine, guard.permit(), collection, bytes).await;
    guard.finish(result)
}

pub(crate) async fn handle_import_snapshot_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    bytes: &[u8],
) -> Result<QueryResult, LiteError> {
    // The edge gate of an `__edges__` collection holds until the CSR takes the
    // imported edges, so no edge unit runs between its check and its apply.
    #[cfg(feature = "graph")]
    let edges = engine.edge_unit_handles();
    #[cfg(feature = "graph")]
    let edge_gate = edges.remote_edge_gate(collection).await;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    // The snapshot is this device's own state, so nothing is staged for Origin.
    let changed: BTreeSet<String> = {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        history.import_local(&mut crdt, collection, bytes)?
    }
    .into_iter()
    .collect();
    // Each changed row keeps its stored valid interval.
    let mut valid_times = RowValidTimes::new(collection, history.keeps_history());
    for id in &changed {
        valid_times
            .resolve(&*engine.storage, id, ValidTimeChange::default())
            .await?;
    }
    // The CSR takes the imported edges as the batch's last publication step.
    #[cfg(feature = "graph")]
    {
        let (refresh, outcome) =
            edges.remote_edge_publication(edges.remote_edge_delta(collection, &changed), edge_gate);
        history
            .record_remote_then(engine, collection, valid_times.intervals(), refresh)
            .await?;
        outcome.into_result()?;
    }
    #[cfg(not(feature = "graph"))]
    {
        let _ = changed;
        history
            .record_remote_then(
                engine,
                collection,
                valid_times.intervals(),
                Box::new(NoopFinalizer),
            )
            .await?;
    }
    Ok(QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: 1,
        command: None,
    })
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

/// Set the conflict resolution policy for a CRDT collection.
pub async fn handle_set_policy<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    policy_json: &str,
) -> Result<QueryResult, LiteError> {
    let policy: nodedb_crdt::CollectionPolicy =
        sonic_rs::from_str(policy_json).map_err(|e| LiteError::BadRequest {
            detail: format!("invalid CollectionPolicy JSON: {e}"),
        })?;

    let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
    crdt.set_policy(collection, policy);

    Ok(QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: 1,
        command: None,
    })
}
