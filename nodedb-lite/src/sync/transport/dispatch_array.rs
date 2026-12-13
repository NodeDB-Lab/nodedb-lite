//! `ArrayReject` and `PingPong` handling for the array push path, the
//! catch-up an undecodable inbound array frame forces, and the end or
//! refusal of each catch-up.
//!
//! Every frame arrives on the ordered receive loop. Every reject for a window
//! is therefore applied before the pong that closes the window, and every
//! frame of a catch-up before its `ArrayCatchupComplete`.

use std::sync::Arc;

use nodedb_types::sync::wire::{
    ArrayAdvisoryKind, ArrayAdvisoryRefusedMsg, ArrayCatchupCompleteMsg, ArrayRejectMsg,
    ArrayRejectReason, PingPongMsg, SyncFrame,
};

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
    match msg.reason {
        ArrayRejectReason::Unauthenticated => {
            client.pause_if_auth_rejected("unauthenticated").await;
        }
        ArrayRejectReason::PermissionDenied => {
            client.pause_if_auth_rejected("permission_denied").await;
        }
        _ => {}
    }
    if let Some(request) = delegate.handle_array_reject(&msg).await {
        client.queue_array_catchup(request).await;
    }
}

/// Apply an `ArrayDelta`, `ArrayDeltaBatch`, `ArraySnapshot` or
/// `ArraySnapshotChunk` whose body did not decode.
///
/// The frame names no array, so the skipped op is unknown. Every array's
/// catch-up high-water mark holds, so no later op moves a mark past it. The
/// push loop sends a catch-up request per array from its mark on its next
/// tick. Origin answers each with every op from the mark. A mark below
/// Origin's GC boundary gets its snapshot first. Each catch-up's end marker
/// releases the hold on its array.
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

/// Apply an `ArrayAdvisoryRefused`: Origin refused an `ArrayAck` or an
/// `ArrayCatchupRequest`.
///
/// The refusal names no local op, so the push window and the pending queue
/// stay unchanged. A refused ack only delays Origin's GC frontier. A refused
/// catch-up ends with no end marker. Origin can refuse it part way, for an
/// op it cannot encode, so the array's mark holds as for a skipped op. The
/// next session's catch-up round asks again from the held mark.
///
/// An undecodable refusal names neither the request nor the array. It can
/// be a catch-up refusal, so every mark holds.
pub(super) async fn handle_array_advisory_refused(
    client: &SyncClient,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(msg) = decode_body::<ArrayAdvisoryRefusedMsg>(
        client,
        frame,
        "every array's catch-up mark holds until a later catch-up completes",
    )
    .await
    else {
        delegate.handle_array_catchup_refused(&ArrayAdvisoryRefusedMsg {
            array: String::new(),
            request: ArrayAdvisoryKind::CatchupRequest,
            reason: ArrayRejectReason::ShapeInvalid,
            detail: "the refusal body did not decode".into(),
            request_id: None,
        });
        return;
    };
    tracing::warn!(
        array = %msg.array,
        request = ?msg.request,
        request_id = ?msg.request_id,
        reason = ?msg.reason,
        class = ?msg.reason.class(),
        detail = %msg.detail,
        "Origin refused an advisory array request"
    );
    match msg.request {
        ArrayAdvisoryKind::CatchupRequest => delegate.handle_array_catchup_refused(&msg),
        ArrayAdvisoryKind::Ack => {}
    }
}

/// Apply an `ArrayCatchupComplete`: Origin sent the last frame of a
/// catch-up. An undecodable one names no array, so no mark moves and no
/// hold is released.
pub(super) async fn handle_array_catchup_complete(
    client: &SyncClient,
    delegate: &Arc<dyn SyncDelegate>,
    frame: &SyncFrame,
) {
    let Ok(msg) = decode_body::<ArrayCatchupCompleteMsg>(
        client,
        frame,
        "no catch-up mark moves; every hold stays",
    )
    .await
    else {
        return;
    };
    delegate.handle_array_catchup_complete(&msg).await;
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

#[cfg(test)]
mod tests {
    use nodedb_array::sync::hlc::Hlc;
    use nodedb_array::sync::replica_id::ReplicaId;
    use nodedb_types::sync::wire::SyncMessageType;

    use super::*;
    use crate::sync::SyncConfig;
    use crate::sync::array::inbound::fixtures::simple_schema;
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

    fn hlc(ms: u64) -> Hlc {
        Hlc::new(ms, 0, ReplicaId::new(9)).unwrap()
    }

    async fn fixture() -> (
        Arc<NodeDbLite<PagedbStorageMem>>,
        Arc<SyncClient>,
        Arc<dyn SyncDelegate>,
    ) {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: true,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.create_array("a", simple_schema("a")).await.unwrap();
        db.create_array("b", simple_schema("b")).await.unwrap();
        let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
        let delegate: Arc<dyn SyncDelegate> = db.clone();
        (db, client, delegate)
    }

    fn complete_frame(array: &str, through: Hlc, request_id: Option<u64>) -> SyncFrame {
        SyncFrame::try_encode(
            SyncMessageType::ArrayCatchupComplete,
            &ArrayCatchupCompleteMsg {
                array: array.into(),
                through_hlc_bytes: through.to_bytes(),
                request_id,
            },
        )
        .expect("encode ArrayCatchupComplete")
    }

    fn refused_frame(
        array: &str,
        request: ArrayAdvisoryKind,
        reason: ArrayRejectReason,
        request_id: Option<u64>,
    ) -> SyncFrame {
        SyncFrame::try_encode(
            SyncMessageType::ArrayAdvisoryRefused,
            &ArrayAdvisoryRefusedMsg {
                array: array.into(),
                request,
                reason,
                detail: "refused".into(),
                request_id,
            },
        )
        .expect("encode ArrayAdvisoryRefused")
    }

    #[tokio::test]
    async fn catchup_complete_pairs_by_request_id_and_ignores_none_lag_recovery() {
        let (db, client, delegate) = fixture().await;
        let tracker = db.array_inbound.catchup_tracker();
        tracker.record("a", hlc(100)).await.unwrap();

        let req1 = tracker.build_request("a");
        delegate.array_catchup_sent(&req1.array, req1.request_id);
        tracker.hold_mark("a").unwrap();
        let req2 = tracker.build_request("a");
        delegate.array_catchup_sent(&req2.array, req2.request_id);
        assert!(req1.request_id < req2.request_id);

        // Origin lag recovery (request_id: None) releases no hold.
        handle_array_catchup_complete(&client, &delegate, &complete_frame("a", hlc(500), None))
            .await;
        assert_eq!(tracker.last_seen("a"), hlc(100));

        // Out-of-order completion for req2 releases the hold before req2.
        handle_array_catchup_complete(
            &client,
            &delegate,
            &complete_frame("a", hlc(500), Some(req2.request_id)),
        )
        .await;
        assert_eq!(tracker.last_seen("a"), hlc(500));

        // A hold set after req2 is not released by late completion of req1.
        tracker.hold_mark("a").unwrap();
        handle_array_catchup_complete(
            &client,
            &delegate,
            &complete_frame("a", hlc(900), Some(req1.request_id)),
        )
        .await;
        assert_eq!(tracker.last_seen("a"), hlc(500));

        db.shutdown().await;
    }

    #[tokio::test]
    async fn advisory_refused_pairs_by_request_id_and_none_keeps_unrelated_holds() {
        let (db, client, delegate) = fixture().await;
        let tracker = db.array_inbound.catchup_tracker();
        tracker.record("a", hlc(100)).await.unwrap();
        tracker.record("b", hlc(100)).await.unwrap();
        tracker.hold_mark("a").unwrap();
        tracker.hold_mark("b").unwrap();

        let req_a = tracker.build_request("a");
        let req_b = tracker.build_request("b");
        delegate.array_catchup_sent(&req_a.array, req_a.request_id);
        delegate.array_catchup_sent(&req_b.array, req_b.request_id);

        // Ack refusal and request_id: None on "a" leave "b" unaffected.
        handle_array_advisory_refused(
            &client,
            &delegate,
            &refused_frame(
                "b",
                ArrayAdvisoryKind::Ack,
                ArrayRejectReason::EngineUnavailable,
                None,
            ),
        )
        .await;
        handle_array_advisory_refused(
            &client,
            &delegate,
            &refused_frame(
                "a",
                ArrayAdvisoryKind::CatchupRequest,
                ArrayRejectReason::EngineUnavailable,
                None,
            ),
        )
        .await;
        handle_array_catchup_complete(
            &client,
            &delegate,
            &complete_frame("b", hlc(400), Some(req_b.request_id)),
        )
        .await;
        assert_eq!(tracker.last_seen("b"), hlc(400));

        // Refusing req_a with ArrayUnknown ends req_a and keeps "a" held.
        handle_array_advisory_refused(
            &client,
            &delegate,
            &refused_frame(
                "a",
                ArrayAdvisoryKind::CatchupRequest,
                ArrayRejectReason::ArrayUnknown,
                Some(req_a.request_id),
            ),
        )
        .await;
        handle_array_catchup_complete(
            &client,
            &delegate,
            &complete_frame("a", hlc(900), Some(req_a.request_id)),
        )
        .await;
        assert_eq!(tracker.last_seen("a"), hlc(100));

        // Undecodable refusal holds every array's mark.
        let mut bad_frame =
            SyncFrame::new_msgpack(SyncMessageType::ArrayAdvisoryRefused, &()).expect("encode");
        bad_frame.body = vec![0xc1];
        handle_array_advisory_refused(&client, &delegate, &bad_frame).await;
        tracker.record("b", hlc(999)).await.unwrap();
        assert_eq!(tracker.last_seen("b"), hlc(400));

        db.shutdown().await;
    }

    #[tokio::test]
    async fn array_reject_unauthenticated_and_permission_denied_pause_for_auth() {
        let (db, client, delegate) = fixture().await;
        let frame = SyncFrame::try_encode(
            SyncMessageType::ArrayReject,
            &ArrayRejectMsg {
                array: "a".into(),
                op_hlc_bytes: hlc(1).to_bytes(),
                reason: ArrayRejectReason::Unauthenticated,
                detail: "expired".into(),
            },
        )
        .unwrap();
        handle_array_reject(&client, &delegate, &frame).await;
        assert!(client.is_push_paused_for_auth().await);

        let provider: crate::sync::client::TokenProvider =
            Arc::new(|| Box::pin(async { Some("fresh".into()) }));
        let perm_client = Arc::new(SyncClient::new(
            SyncConfig::new("ws://unused", "unused").with_token_provider(provider, 0),
        ));
        let perm_frame = SyncFrame::try_encode(
            SyncMessageType::ArrayReject,
            &ArrayRejectMsg {
                array: "a".into(),
                op_hlc_bytes: hlc(2).to_bytes(),
                reason: ArrayRejectReason::PermissionDenied,
                detail: "denied".into(),
            },
        )
        .unwrap();
        handle_array_reject(&perm_client, &delegate, &perm_frame).await;
        assert!(perm_client.is_push_paused_for_auth().await);

        db.shutdown().await;
    }
}
