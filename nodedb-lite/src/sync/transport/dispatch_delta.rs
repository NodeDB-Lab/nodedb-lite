//! `DeltaAck` and `DeltaReject`: Origin's answers to one CRDT `DeltaPush`.
//!
//! An answer whose body does not decode names no delta. The delta stays in
//! flight. The stale-timeout pass evicts it, and the push loop sends it
//! again.

use std::sync::Arc;

use nodedb_types::sync::wire::{AckStatus, DeltaAckMsg, DeltaRejectMsg, SyncFrame};

use super::inbound_body::decode_body;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

/// What Lite does with a delta answer whose body does not decode.
const UNDECODABLE_ANSWER: &str = "delta stays in flight until the stale-timeout pass evicts it";

pub(super) async fn handle_delta_ack(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(ack) = decode_body::<DeltaAckMsg>(client, frame, UNDECODABLE_ANSWER).await else {
        return;
    };
    match &ack.status {
        AckStatus::Applied | AckStatus::Duplicate => {
            // DeltaAckMsg does not carry a collection field so we
            // cannot derive a stream_id to advance the frontier here.
            // The durable last_assigned from StreamSeqTracker already
            // prevents re-sending un-acked seqs; frontier advancement
            // for CRDT deltas is deferred until DeltaAckMsg gains a
            // collection field.
            delegate.acknowledge(ack.mutation_id);
        }
        AckStatus::Accepted => {
            // Provisional: Origin admitted the delta but has not
            // applied it. Keep it queued until a terminal status
            // arrives.
            tracing::trace!(
                mutation_id = ack.mutation_id,
                "DeltaAck: accepted, awaiting apply outcome"
            );
        }
        AckStatus::Fenced => {
            // Origin did NOT apply this delta — the producer epoch
            // was rejected. Retiring it here would drop the write;
            // it stays queued for re-push after the producer
            // identity is re-established.
            tracing::error!(
                mutation_id = ack.mutation_id,
                "DeltaAck: producer fenced by Origin; halting push, \
                 delta retained for re-send"
            );
            client.set_fenced();
        }
        AckStatus::Gap { expected } => {
            // Origin did NOT apply this delta — it expected a
            // different sequence number. The delta stays queued so
            // the push loop re-sends it at its stable seq.
            tracing::warn!(
                mutation_id = ack.mutation_id,
                expected,
                "DeltaAck: sequence gap detected by Origin; delta \
                 retained for re-send"
            );
        }
        AckStatus::Rejected { reason } => {
            // Terminal failure: per the wire contract this delta
            // "will never apply". Unlike `Fenced` (recoverable once
            // the producer identity is re-established) and `Gap`
            // (recoverable by re-sending at the right seq), there is
            // nothing to retry — retaining it would stall the queue
            // forever behind a message Origin has permanently
            // refused. So it is retired, which DOES drop the write:
            // logged at ERROR with Origin's reason so the loss is
            // never silent.
            tracing::error!(
                mutation_id = ack.mutation_id,
                reason = %reason,
                "DeltaAck: Origin permanently rejected this delta; \
                 dropping it — the write is LOST and will not retry"
            );
            delegate.acknowledge(ack.mutation_id);
        }
    }
    client.handle_delta_ack(&ack).await;
}

pub(super) async fn handle_delta_reject(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(reject) = decode_body::<DeltaRejectMsg>(client, frame, UNDECODABLE_ANSWER).await else {
        return;
    };
    // A stale incarnation is no fault of the row. Policy
    // resolution would delete it, so it never runs here.
    if reject
        .compensation
        .as_ref()
        .is_some_and(crate::sync::client::is_incarnation_mismatch)
    {
        super::dispatch_schema::handle_incarnation_reject(client, delegate, &reject).await;
        return;
    }
    // Detect auth-related rejection → pause push, trigger token refresh.
    if matches!(
        &reject.compensation,
        Some(nodedb_types::sync::compensation::CompensationHint::PermissionDenied)
    ) && client.config().token_provider.is_some()
    {
        client.pause_for_auth().await;
    }

    // A peer-id collision is the one refusal the client can act on
    // by itself, and the one it must: every later write carries the
    // same refused id, so a replica that only reports it is
    // permanently unable to sync. Rotating re-authors the local
    // documents under a new identity and re-queues this delta with
    // them, so it replaces the rollback rather than following it.
    let collision = reject
        .compensation
        .as_ref()
        .is_some_and(|hint| hint.is_peer_id_collision());
    if collision {
        delegate.rotate_peer_id().await;
    } else if let Some(hint) = &reject.compensation {
        delegate.reject_with_policy(reject.mutation_id, hint).await;
    } else {
        delegate.reject(reject.mutation_id).await;
    }
    client.handle_delta_reject(&reject).await;
}
