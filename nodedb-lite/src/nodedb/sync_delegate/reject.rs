//! Reacting to Origin's refusal of a pushed delta.

use nodedb_types::sync::compensation::CompensationHint;

use crate::engine::crdt::RejectRowChange;
use crate::error::LiteError;
use crate::nodedb::core::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
#[cfg(feature = "sql")]
use crate::query::document_ops::reject_rollback::apply_reject_decision;
use crate::storage::engine::StorageEngine;

/// The constraint Origin names when a delta's Loro peer id belongs to another
/// replica. It is not an application constraint: no policy can resolve it,
/// because nothing about the row is wrong.
const PEER_ID_COLLISION: &str = "peer_id_collision";

/// Whether a refusal says this replica's producer identity is unusable rather
/// than that its data is.
pub(super) fn is_peer_id_collision(hint: &CompensationHint) -> bool {
    matches!(hint, CompensationHint::Custom { constraint, .. } if constraint == PEER_ID_COLLISION)
}

pub(super) async fn handle_reject_with_policy_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    mutation_id: u64,
    hint: &CompensationHint,
) -> nodedb_types::error::NodeDbResult<()> {
    // A peer-id collision never reaches the policy path. Policy resolution
    // treats an unrecognised refusal as a constraint the row violated: it
    // deletes the local row and drops the delta. Here the row is valid and
    // Origin never saw it — only the identity it travelled under was refused —
    // so that resolution would destroy the write and leave the replica pushing
    // the next one under the same refused id. Recovery is handled by
    // `rotate_peer_id`, which re-queues this delta with the rest.
    if is_peer_id_collision(hint) {
        tracing::warn!(
            mutation_id,
            "Origin refused this delta's Loro peer id as another replica's — \
             rotating the local peer id and resyncing"
        );
        return Ok(());
    }

    let guard = db.fts_state.admit_mutation().await?;
    let result = async {
        // The policy decides first. Its row change then commits with the
        // row's history and derived index entries, as a local write does.
        let decision = db
            .crdt
            .lock_or_recover()
            .decide_reject_with_policy(mutation_id, hint)?;
        let Some(mut decision) = decision else {
            tracing::debug!(
                mutation_id,
                "SyncDelegate: reject_with_policy — delta not found"
            );
            return Ok(());
        };
        match &decision.resolution {
            nodedb_crdt::PolicyResolution::AutoResolved(action) => {
                tracing::info!(
                    mutation_id,
                    action = ?action,
                    "SyncDelegate: delta auto-resolved by policy"
                );
            }
            nodedb_crdt::PolicyResolution::Deferred {
                retry_after_ms,
                attempt,
                ..
            } => {
                tracing::info!(
                    mutation_id,
                    retry_after_ms,
                    attempt,
                    "SyncDelegate: delta deferred for retry"
                );
            }
            nodedb_crdt::PolicyResolution::Escalate { .. } => {
                tracing::warn!(mutation_id, "SyncDelegate: delta escalated to DLQ (policy)");
            }
            nodedb_crdt::PolicyResolution::WebhookRequired { webhook_url, .. } => {
                tracing::warn!(
                    mutation_id,
                    webhook_url,
                    "SyncDelegate: delta requires webhook (not supported on Lite)"
                );
                decision.change = RejectRowChange::Rollback;
                decision.retire = true;
            }
        }
        #[cfg(feature = "sql")]
        apply_reject_decision(&db.query_engine, guard.permit(), mutation_id, &decision).await?;
        #[cfg(not(feature = "sql"))]
        let _ = (db, &decision);
        Ok::<(), LiteError>(())
    }
    .await
    .map_err(nodedb_types::error::NodeDbError::from);
    guard.finish(result)
}
