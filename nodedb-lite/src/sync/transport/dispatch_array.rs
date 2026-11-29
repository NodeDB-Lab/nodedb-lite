//! `ArrayReject` and `PingPong` handling for the array push path, and the
//! catch-up an undecodable inbound array frame forces.
//!
//! Both frames arrive on the ordered receive loop. Every reject for a window
//! is therefore applied before the pong that closes the window.

use std::sync::Arc;

use nodedb_types::sync::wire::{ArrayAdvisoryRefusedMsg, ArrayRejectMsg, PingPongMsg, SyncFrame};

use super::inbound_body::decode_body;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

/// Apply an `ArrayReject` to the push window, then to the delegate.
///
/// The window records which in-flight op Origin refused and what follows: a
/// schema re-send, a park until the next session, or nothing. The delegate
/// removes a permanently refused op from the pending queue and returns a
/// catch-up request for a `RetentionFloor` reject, which the push loop sends
/// on its next tick.
pub(super) async fn handle_array_reject(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    // The reject names no op, so the pong that closes the window holds every
    // op in it until the next session. None is retired as applied.
    let Ok(msg) = decode_body::<ArrayRejectMsg>(
        client,
        frame,
        "the open array window is held until the next session",
    )
    .await
    else {
        client.array_push().lock().await.record_undecodable_reject();
        return;
    };
    client.array_push().lock().await.record_reject(&msg);
    if let Some(request) = delegate.handle_array_reject(&msg).await {
        client.queue_array_catchup(request).await;
    }
}

/// Apply an `ArrayDelta`, `ArrayDeltaBatch`, `ArraySnapshot` or
/// `ArraySnapshotChunk` whose body did not decode.
///
/// The frame names no array, so the skipped op is unknown. Every array's
/// catch-up high-water mark holds until the next session, so no later op
/// moves a mark past it. The push loop sends a catch-up request per array
/// from its mark on its next tick. Origin answers each with every op from
/// the mark. A mark below Origin's GC boundary gets its snapshot first.
pub(super) async fn catch_up_after_undecodable_frame(
    client: &SyncClient,
    delegate: &Arc<dyn SyncDelegate>,
) {
    let requests = delegate.hold_array_catchup();
    let arrays = requests.len();
    for request in requests {
        client.queue_array_catchup(request).await;
    }
    tracing::warn!(
        arrays,
        "array frame did not decode; catching up every array from its held mark"
    );
}

/// Log an `ArrayAdvisoryRefused`: Origin refused an `ArrayAck` or an
/// `ArrayCatchupRequest`.
///
/// The refusal names no local op, so the push window and the pending queue
/// stay unchanged. A refused ack only delays Origin's GC frontier. A refused
/// catch-up request is sent again by the next session's catch-up round.
pub(super) async fn handle_array_advisory_refused(client: &SyncClient, frame: &SyncFrame) {
    let Ok(msg) =
        decode_body::<ArrayAdvisoryRefusedMsg>(client, frame, "advisory refusal ignored").await
    else {
        return;
    };
    tracing::warn!(
        array = %msg.array,
        request = ?msg.request,
        reason = ?msg.reason,
        class = ?msg.reason.class(),
        detail = %msg.detail,
        "Origin refused an advisory array request"
    );
}

/// Close the open array window when a pong carries its barrier token, and
/// retire every op in it Origin did not refuse.
///
/// A ping from Origin needs no answer: `ping_loop` keeps the link alive. A
/// pong to a `ping_loop` ping carries a wall-clock timestamp, which never
/// matches a barrier token.
pub(super) async fn handle_ping_pong(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    // An undecodable pong leaves the window open. The barrier timeout
    // abandons it, and its ops are re-sent.
    let Ok(msg) = decode_body::<PingPongMsg>(
        client,
        frame,
        "array window stays open until the barrier timeout",
    )
    .await
    else {
        return;
    };
    if !msg.is_pong {
        tracing::trace!("received ping from Origin");
        return;
    }
    let Some(outcome) = client
        .array_push()
        .lock()
        .await
        .complete_barrier(msg.timestamp_ms)
    else {
        return;
    };
    if outcome.parked_unattributed > 0 {
        tracing::error!(
            ops = outcome.parked_unattributed,
            "array push: Origin refused a frame without naming the op; the window's ops \
             stay queued until the next session"
        );
    }
    if outcome.confirmed.is_empty() {
        return;
    }
    match delegate.retire_array_ops(&outcome.confirmed).await {
        Ok(()) => tracing::debug!(
            ops = outcome.confirmed.len(),
            "array push: Origin applied the window; ops retired"
        ),
        Err(e) => tracing::warn!(
            error = %e,
            "array push: retiring applied ops failed; they stay queued and the next session \
             re-sends them, which Origin deduplicates by HLC"
        ),
    }
}
