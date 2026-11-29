//! `ShapeSnapshotReject` answers from Origin.
//!
//! Origin answers every refused `ShapeSubscribe` and `ResyncRequest` with a
//! reject that names the shape and carries a refusal class. The class
//! decides what Lite does:
//!
//! - `Retryable`: the refused request goes out again after a capped backoff.
//!   A resync of the shape that awaits an answer is owed again. A subscribe
//!   that awaits one is owed again too. A shape that awaits neither owes its
//!   subscribe again.
//! - `Permanent`: the shape's awaiting subscribe and resync are released.
//!   The refusal is a [`SyncFault::ShapeRefused`]. A refusal of the shape
//!   definition also drops the shape from the shape set.
//!
//! A reject with an empty shape ID answers a request whose body Origin
//! failed to decode. It names no shape, so its class applies to every
//! request that awaits an answer. A retryable one owes each request again
//! after its backoff. A permanent one releases each request, and its fault
//! carries the empty shape ID. A request Origin did read still gets its own
//! answer, and that answer applies by name.
//!
//! [`SyncFault::ShapeRefused`]: super::SyncFault::ShapeRefused

use nodedb_types::sync::wire::{ShapeRefusalClass, ShapeSnapshotRefusal, ShapeSnapshotRejectMsg};

use super::state::SyncClient;

/// What a `ShapeSnapshotReject` did to the shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShapeRejectOutcome {
    /// The refused request goes out again after a backoff.
    Retry,
    /// The shape stays. The next connect subscribes it again.
    Held,
    /// The shape left the shape set: no re-subscribe can succeed.
    Dropped,
}

/// Whether `refusal` refuses the shape definition itself. Such a shape fails
/// the same way on every connect, so it leaves the shape set. Every refusal
/// is named, so an added refusal is a compile error here.
fn refuses_definition(refusal: ShapeSnapshotRefusal) -> bool {
    match refusal {
        ShapeSnapshotRefusal::PolicyRefused
        | ShapeSnapshotRefusal::InvalidPredicate
        | ShapeSnapshotRefusal::InvalidCollection => true,
        ShapeSnapshotRefusal::QueryFailed
        | ShapeSnapshotRefusal::MalformedRows
        | ShapeSnapshotRefusal::ShapeLimitReached
        | ShapeSnapshotRefusal::RateLimited
        | ShapeSnapshotRefusal::Unauthenticated
        | ShapeSnapshotRefusal::PermissionDenied
        | ShapeSnapshotRefusal::UnknownShape
        | ShapeSnapshotRefusal::AdmissionDenied
        | ShapeSnapshotRefusal::QuotaExceeded
        | ShapeSnapshotRefusal::AdmissionUnavailable
        | ShapeSnapshotRefusal::MalformedRequest => false,
    }
}

impl SyncClient {
    /// Apply a `ShapeSnapshotReject` by the class it carries.
    pub(crate) async fn handle_shape_snapshot_reject(
        &self,
        reject: &ShapeSnapshotRejectMsg,
        now_ms: u64,
    ) -> ShapeRejectOutcome {
        if reject.shape_id.is_empty() {
            return self.apply_unattributed_reject(reject, now_ms).await;
        }
        match reject.class {
            ShapeRefusalClass::Retryable => {
                let wait_ms = self.retry_refused_shape(&reject.shape_id, now_ms).await;
                tracing::debug!(
                    shape_id = %reject.shape_id,
                    refusal = ?reject.refusal,
                    detail = %reject.detail,
                    wait_ms,
                    "Origin refused the shape request for now; sending it again after backoff"
                );
                ShapeRejectOutcome::Retry
            }
            ShapeRefusalClass::Permanent => {
                self.refuse_shape(reject).await;
                if !refuses_definition(reject.refusal) {
                    return ShapeRejectOutcome::Held;
                }
                self.shapes.lock().await.unsubscribe(&reject.shape_id);
                self.last_seen_lsn.lock().await.remove(&reject.shape_id);
                ShapeRejectOutcome::Dropped
            }
        }
    }

    /// Owe the refused request of `shape_id` again after its backoff
    /// counted from `now_ms`. Returns the longest wait in milliseconds.
    async fn retry_refused_shape(&self, shape_id: &str, now_ms: u64) -> u64 {
        let resync_wait = self.resyncs.lock().await.retry(shape_id, now_ms);
        let mut subscribes = self.shape_subscribes.lock().await;
        let subscribe_awaits = subscribes.is_awaiting(shape_id);
        match resync_wait {
            // Only the resync awaited an answer, so only the resync goes out.
            Some(wait_ms) if !subscribe_awaits => wait_ms,
            resync_wait => subscribes
                .owe_after_backoff(shape_id, now_ms)
                .max(resync_wait.unwrap_or(0)),
        }
    }

    /// Record a refusal no retry this session can lift. It answers the
    /// shape's subscribe and its resync, so neither awaits Origin.
    async fn refuse_shape(&self, reject: &ShapeSnapshotRejectMsg) {
        self.shape_subscribes.lock().await.release(&reject.shape_id);
        self.resyncs.lock().await.answered(&reject.shape_id);
        self.faults
            .lock()
            .await
            .refuse_shape(&reject.shape_id, reject.refusal, &reject.detail);
        tracing::error!(
            shape_id = %reject.shape_id,
            refusal = ?reject.refusal,
            detail = %reject.detail,
            "Origin refused the shape request"
        );
    }

    /// Apply a reject with an empty shape ID to every request that awaits
    /// an answer.
    async fn apply_unattributed_reject(
        &self,
        reject: &ShapeSnapshotRejectMsg,
        now_ms: u64,
    ) -> ShapeRejectOutcome {
        match reject.class {
            ShapeRefusalClass::Retryable => {
                let shapes = self.record_undecodable_shape_answer(now_ms).await;
                let resyncs = self.record_undecodable_resync_answer(now_ms).await;
                tracing::warn!(
                    shapes = ?shapes,
                    resyncs = ?resyncs,
                    refusal = ?reject.refusal,
                    detail = %reject.detail,
                    "Origin refused an undecodable shape request for now; every unanswered \
                     subscribe and resync goes out again after backoff"
                );
                ShapeRejectOutcome::Retry
            }
            ShapeRefusalClass::Permanent => {
                let shapes = self.shape_subscribes.lock().await.release_unanswered();
                let resyncs = self.resyncs.lock().await.release_unanswered();
                self.faults
                    .lock()
                    .await
                    .refuse_shape("", reject.refusal, &reject.detail);
                tracing::error!(
                    shapes = ?shapes,
                    resyncs = ?resyncs,
                    refusal = ?reject.refusal,
                    detail = %reject.detail,
                    "Origin refused an undecodable shape request; every unanswered \
                     subscribe and resync is released"
                );
                ShapeRejectOutcome::Held
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};
    use nodedb_types::sync::wire::{ResyncReason, ResyncRequestMsg};

    use super::*;
    use crate::sync::client::{SyncConfig, SyncFault};

    /// Far past every backoff.
    const LATER_MS: u64 = 1_000_000;

    const RETRYABLE: [ShapeSnapshotRefusal; 4] = [
        ShapeSnapshotRefusal::QueryFailed,
        ShapeSnapshotRefusal::RateLimited,
        ShapeSnapshotRefusal::QuotaExceeded,
        ShapeSnapshotRefusal::AdmissionUnavailable,
    ];

    /// Every permanent refusal and what it does to the shape set.
    const PERMANENT: [(ShapeSnapshotRefusal, ShapeRejectOutcome); 10] = [
        (
            ShapeSnapshotRefusal::PolicyRefused,
            ShapeRejectOutcome::Dropped,
        ),
        (
            ShapeSnapshotRefusal::MalformedRows,
            ShapeRejectOutcome::Held,
        ),
        (
            ShapeSnapshotRefusal::InvalidPredicate,
            ShapeRejectOutcome::Dropped,
        ),
        (
            ShapeSnapshotRefusal::ShapeLimitReached,
            ShapeRejectOutcome::Held,
        ),
        (
            ShapeSnapshotRefusal::Unauthenticated,
            ShapeRejectOutcome::Held,
        ),
        (
            ShapeSnapshotRefusal::PermissionDenied,
            ShapeRejectOutcome::Held,
        ),
        (ShapeSnapshotRefusal::UnknownShape, ShapeRejectOutcome::Held),
        (
            ShapeSnapshotRefusal::AdmissionDenied,
            ShapeRejectOutcome::Held,
        ),
        (
            ShapeSnapshotRefusal::InvalidCollection,
            ShapeRejectOutcome::Dropped,
        ),
        (
            ShapeSnapshotRefusal::MalformedRequest,
            ShapeRejectOutcome::Held,
        ),
    ];

    fn client() -> SyncClient {
        SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"))
    }

    fn shape(id: &str) -> ShapeDefinition {
        ShapeDefinition {
            shape_id: id.into(),
            tenant_id: 1,
            shape_type: ShapeType::Document {
                collection: "orders".into(),
                predicate: Vec::new(),
            },
            description: String::new(),
            field_filter: vec![],
        }
    }

    fn reject(id: &str, refusal: ShapeSnapshotRefusal) -> ShapeSnapshotRejectMsg {
        ShapeSnapshotRejectMsg::new(id, refusal, "refused")
    }

    fn resync(id: &str) -> ResyncRequestMsg {
        ResyncRequestMsg {
            reason: ResyncReason::SequenceGap {
                expected: 2,
                received: 5,
            },
            from_mutation_id: 2,
            collection: String::new(),
            shape_id: id.into(),
        }
    }

    /// A client holding `ids`, with each subscribe sent and awaiting its
    /// answer.
    async fn awaiting_subscribes(ids: &[&str]) -> SyncClient {
        let client = client();
        for id in ids {
            client.shapes().lock().await.subscribe(shape(id));
        }
        client.owe_every_shape_subscribe().await;
        assert_eq!(client.due_shape_subscribes(0).await.len(), ids.len());
        client
    }

    /// A client holding `id`, with its subscribe answered and a resync of it
    /// sent and awaiting its answer.
    async fn awaiting_resync(id: &str) -> SyncClient {
        let client = client();
        client.shapes().lock().await.subscribe(shape(id));
        client.set_pending_resync(resync(id)).await;
        assert_eq!(client.due_resyncs(0).await.len(), 1);
        client
    }

    fn refused_shapes(faults: &[SyncFault]) -> Vec<(String, ShapeSnapshotRefusal)> {
        faults
            .iter()
            .filter_map(|fault| match fault {
                SyncFault::ShapeRefused {
                    shape_id, refusal, ..
                } => Some((shape_id.clone(), *refusal)),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn a_rate_limited_subscribe_retries_after_a_growing_backoff() {
        let client = client();
        client.shapes().lock().await.subscribe(shape("s"));
        let limited = reject("s", ShapeSnapshotRefusal::RateLimited);
        assert_eq!(
            client.handle_shape_snapshot_reject(&limited, 1_000).await,
            ShapeRejectOutcome::Retry
        );
        assert!(client.due_shape_subscribes(1_100).await.is_empty());
        assert_eq!(client.due_shape_subscribes(1_200).await.len(), 1);
        client.handle_shape_snapshot_reject(&limited, 2_000).await;
        assert!(client.due_shape_subscribes(2_300).await.is_empty());
        assert_eq!(client.due_shape_subscribes(2_400).await.len(), 1);
        assert!(client.sync_faults().await.is_empty());
    }

    #[tokio::test]
    async fn every_retryable_refusal_owes_the_subscribe_again() {
        for refusal in RETRYABLE {
            let client = awaiting_subscribes(&["s"]).await;
            assert_eq!(
                client
                    .handle_shape_snapshot_reject(&reject("s", refusal), 1_000)
                    .await,
                ShapeRejectOutcome::Retry,
                "{refusal:?}"
            );
            assert!(
                client.due_shape_subscribes(1_100).await.is_empty(),
                "{refusal:?} waits its backoff"
            );
            assert_eq!(
                client.due_shape_subscribes(1_200).await.len(),
                1,
                "{refusal:?} subscribes again"
            );
            assert!(client.sync_faults().await.is_empty(), "{refusal:?}");
        }
    }

    #[tokio::test]
    async fn every_permanent_refusal_releases_the_subscribe_and_is_a_fault() {
        for (refusal, outcome) in PERMANENT {
            let client = awaiting_subscribes(&["p"]).await;
            assert_eq!(
                client
                    .handle_shape_snapshot_reject(&reject("p", refusal), 0)
                    .await,
                outcome,
                "{refusal:?}"
            );
            assert!(
                client.due_shape_subscribes(LATER_MS).await.is_empty(),
                "{refusal:?} sends no subscribe again this session"
            );
            assert_eq!(
                client.record_undecodable_shape_answer(0).await,
                Vec::<String>::new(),
                "{refusal:?} leaves no subscribe awaiting"
            );
            assert_eq!(
                client.shapes().lock().await.is_subscribed("p"),
                outcome == ShapeRejectOutcome::Held,
                "{refusal:?}"
            );
            assert_eq!(
                refused_shapes(&client.sync_faults().await),
                vec![("p".to_string(), refusal)]
            );
        }
    }

    #[tokio::test]
    async fn the_class_the_reject_carries_decides_the_retry() {
        let client = awaiting_subscribes(&["c"]).await;
        let mut retryable = reject("c", ShapeSnapshotRefusal::PermissionDenied);
        retryable.class = ShapeRefusalClass::Retryable;
        assert_eq!(
            client.handle_shape_snapshot_reject(&retryable, 1_000).await,
            ShapeRejectOutcome::Retry
        );
        assert_eq!(client.due_shape_subscribes(1_200).await.len(), 1);

        let mut permanent = reject("c", ShapeSnapshotRefusal::QueryFailed);
        permanent.class = ShapeRefusalClass::Permanent;
        assert_eq!(
            client.handle_shape_snapshot_reject(&permanent, 2_000).await,
            ShapeRejectOutcome::Held
        );
        assert!(client.due_shape_subscribes(LATER_MS).await.is_empty());
        assert_eq!(
            refused_shapes(&client.sync_faults().await),
            vec![("c".to_string(), ShapeSnapshotRefusal::QueryFailed)]
        );
    }

    #[tokio::test]
    async fn a_permanent_resync_refusal_releases_the_shapes_resync() {
        let client = awaiting_resync("r").await;
        let refused = reject("r", ShapeSnapshotRefusal::UnknownShape);
        assert_eq!(
            client.handle_shape_snapshot_reject(&refused, 0).await,
            ShapeRejectOutcome::Held
        );
        assert!(
            !client.resyncs.lock().await.holds("r"),
            "the shape holds no resync, so a later gap asks for a new one"
        );
        assert!(client.due_resyncs(LATER_MS).await.is_empty());
        assert!(client.due_shape_subscribes(LATER_MS).await.is_empty());
        assert_eq!(
            refused_shapes(&client.sync_faults().await),
            vec![("r".to_string(), ShapeSnapshotRefusal::UnknownShape)]
        );
    }

    #[tokio::test]
    async fn a_retryable_resync_refusal_owes_the_resync_and_not_a_subscribe() {
        let client = awaiting_resync("r").await;
        let refused = reject("r", ShapeSnapshotRefusal::QuotaExceeded);
        assert_eq!(
            client.handle_shape_snapshot_reject(&refused, 1_000).await,
            ShapeRejectOutcome::Retry
        );
        assert!(client.due_resyncs(1_100).await.is_empty());
        let due = client.due_resyncs(1_200).await;
        assert_eq!(due.len(), 1);
        assert_eq!(due[0].shape_id, "r");
        assert!(client.due_shape_subscribes(LATER_MS).await.is_empty());
        assert!(client.sync_faults().await.is_empty());
    }

    #[tokio::test]
    async fn an_unattributed_permanent_refusal_releases_every_awaiting_request() {
        let client = awaiting_subscribes(&["a", "b"]).await;
        client.set_pending_resync(resync("a")).await;
        assert_eq!(client.due_resyncs(0).await.len(), 1);

        let refused = reject("", ShapeSnapshotRefusal::MalformedRequest);
        assert_eq!(
            client.handle_shape_snapshot_reject(&refused, 0).await,
            ShapeRejectOutcome::Held
        );
        assert!(client.record_undecodable_shape_answer(0).await.is_empty());
        assert!(!client.resyncs.lock().await.holds("a"));
        assert!(client.due_shape_subscribes(LATER_MS).await.is_empty());
        assert!(client.shapes().lock().await.is_subscribed("a"));
        assert!(client.shapes().lock().await.is_subscribed("b"));
        assert_eq!(
            refused_shapes(&client.sync_faults().await),
            vec![(String::new(), ShapeSnapshotRefusal::MalformedRequest)]
        );
    }

    #[tokio::test]
    async fn an_unattributed_retryable_refusal_retries_every_awaiting_request() {
        let client = awaiting_subscribes(&["a", "b"]).await;
        client.set_pending_resync(resync("a")).await;
        assert_eq!(client.due_resyncs(0).await.len(), 1);

        let refused = reject("", ShapeSnapshotRefusal::RateLimited);
        assert_eq!(
            client.handle_shape_snapshot_reject(&refused, 1_000).await,
            ShapeRejectOutcome::Retry
        );
        assert!(client.due_shape_subscribes(1_100).await.is_empty());
        assert_eq!(client.due_shape_subscribes(1_200).await.len(), 2);
        assert_eq!(client.due_resyncs(1_200).await.len(), 1);
        assert!(client.sync_faults().await.is_empty());
    }
}
