//! Shape subscriptions Origin holds for the session.
//!
//! Origin registers a session's shapes only through `ShapeSubscribe`, and
//! a reconnect is a new session. So every connect owes Origin a subscribe of
//! every shape, after the handshake ack and its purge frames. The persisted
//! shape set is the source: a restart re-subscribes it.
//!
//! Origin answers a subscribe with a `ShapeSnapshot` or a
//! `ShapeSnapshotReject`. A retryable refusal owes the subscribe again after
//! a capped backoff. Any other refusal is a [`SyncFault::ShapeRefused`].

use std::collections::BTreeMap;
use std::sync::atomic::Ordering;

use nodedb_types::sync::shape::ShapeDefinition;
use nodedb_types::sync::wire::{ShapeSnapshotRefusal, ShapeSnapshotRejectMsg};

use super::state::SyncClient;

/// Delay before the first retry of a refused subscribe, in milliseconds.
/// Origin refills one snapshot token every 100 ms, so two refills pass.
const SUBSCRIBE_BACKOFF_BASE_MS: u64 = 200;

/// Longest delay between retries of one subscribe, in milliseconds.
const SUBSCRIBE_BACKOFF_MAX_MS: u64 = 10_000;

/// The subscribes one session still owes, by shape ID.
#[derive(Debug, Default)]
pub(crate) struct ShapeSubscribeQueue {
    /// Shape ID → the earliest epoch-ms the subscribe goes out.
    owed: BTreeMap<String, u64>,
    /// Shape ID → refusals in a row since the last snapshot.
    attempts: BTreeMap<String, u32>,
}

/// What a `ShapeSnapshotReject` did to the shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ShapeRejectOutcome {
    /// The subscribe goes out again after a backoff.
    Retry,
    /// The shape stays; the next connect subscribes it again.
    Held,
    /// The shape left the shape set: no re-subscribe can succeed.
    Dropped,
}

fn backoff_ms(attempts: u32) -> u64 {
    SUBSCRIBE_BACKOFF_BASE_MS
        .saturating_mul(1u64 << attempts.min(16))
        .min(SUBSCRIBE_BACKOFF_MAX_MS)
}

impl SyncClient {
    /// Add every persisted shape the shape manager lacks, once per process.
    /// A shape the application subscribed before the first connect stays.
    pub(crate) async fn adopt_persisted_shapes(&self, persisted: Vec<ShapeDefinition>) {
        if self.shapes_loaded.swap(true, Ordering::SeqCst) {
            return;
        }
        let mut shapes = self.shapes.lock().await;
        for shape in persisted {
            if !shapes.is_subscribed(&shape.shape_id) {
                shapes.subscribe(shape);
            }
        }
    }

    /// Every shape the shape manager holds, for persisting the shape set.
    pub(crate) async fn shape_definitions(&self) -> Vec<ShapeDefinition> {
        self.shapes
            .lock()
            .await
            .active_definitions()
            .into_iter()
            .cloned()
            .collect()
    }

    /// Owe Origin a subscribe of every shape, due now. A new session holds
    /// no shape at Origin.
    pub(crate) async fn owe_every_shape_subscribe(&self) {
        let ids: Vec<String> = self.shapes.lock().await.active_shape_ids();
        let mut queue = self.shape_subscribes.lock().await;
        queue.owed = ids.into_iter().map(|id| (id, 0)).collect();
        queue.attempts.clear();
    }

    /// Take the owed subscribes due at `now_ms` whose shape is still held.
    pub(crate) async fn due_shape_subscribes(&self, now_ms: u64) -> Vec<ShapeDefinition> {
        let due: Vec<String> = {
            let mut queue = self.shape_subscribes.lock().await;
            let due: Vec<String> = queue
                .owed
                .iter()
                .filter(|(_, not_before)| **not_before <= now_ms)
                .map(|(id, _)| id.clone())
                .collect();
            for id in &due {
                queue.owed.remove(id);
            }
            due
        };
        let shapes = self.shapes.lock().await;
        due.iter()
            .filter_map(|id| shapes.get(id).map(|sub| sub.definition.clone()))
            .collect()
    }

    /// Owe `shapes` again, due now: their subscribe did not go out.
    pub(crate) async fn reowe_shape_subscribes(&self, shapes: &[ShapeDefinition]) {
        let mut queue = self.shape_subscribes.lock().await;
        for shape in shapes {
            queue.owed.insert(shape.shape_id.clone(), 0);
        }
    }

    /// Origin answered the subscribe of `shape_id` with a snapshot.
    pub(crate) async fn shape_subscribe_answered(&self, shape_id: &str) {
        self.shape_subscribes.lock().await.attempts.remove(shape_id);
        self.faults.lock().await.clear_shape(shape_id);
    }

    /// Apply a `ShapeSnapshotReject`. Every refusal is handled by name: a
    /// new one is a compile error here.
    pub(crate) async fn handle_shape_snapshot_reject(
        &self,
        reject: &ShapeSnapshotRejectMsg,
        now_ms: u64,
    ) -> ShapeRejectOutcome {
        match reject.refusal {
            ShapeSnapshotRefusal::RateLimited | ShapeSnapshotRefusal::QueryFailed => {
                let mut queue = self.shape_subscribes.lock().await;
                let attempts = queue.attempts.entry(reject.shape_id.clone()).or_insert(0);
                let wait_ms = backoff_ms(*attempts);
                *attempts = attempts.saturating_add(1);
                queue
                    .owed
                    .insert(reject.shape_id.clone(), now_ms.saturating_add(wait_ms));
                tracing::debug!(
                    shape_id = %reject.shape_id,
                    refusal = ?reject.refusal,
                    wait_ms,
                    "Origin refused the shape subscribe for now; subscribing again after backoff"
                );
                ShapeRejectOutcome::Retry
            }
            // The shape can never subscribe as defined: it leaves the set.
            ShapeSnapshotRefusal::PolicyRefused | ShapeSnapshotRefusal::InvalidPredicate => {
                self.refuse_shape(reject).await;
                self.shapes.lock().await.unsubscribe(&reject.shape_id);
                self.last_seen_lsn.lock().await.remove(&reject.shape_id);
                ShapeRejectOutcome::Dropped
            }
            // Stored rows can change, and the application can unsubscribe
            // another shape: the shape stays for the next connect.
            ShapeSnapshotRefusal::MalformedRows | ShapeSnapshotRefusal::ShapeLimitReached => {
                self.refuse_shape(reject).await;
                ShapeRejectOutcome::Held
            }
        }
    }

    async fn refuse_shape(&self, reject: &ShapeSnapshotRejectMsg) {
        self.shape_subscribes
            .lock()
            .await
            .attempts
            .remove(&reject.shape_id);
        self.faults
            .lock()
            .await
            .refuse_shape(&reject.shape_id, reject.refusal, &reject.detail);
        tracing::error!(
            shape_id = %reject.shape_id,
            refusal = ?reject.refusal,
            detail = %reject.detail,
            "Origin refused the shape subscription"
        );
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::shape::ShapeType;

    use super::*;
    use crate::sync::client::{SyncConfig, SyncFault};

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
        ShapeSnapshotRejectMsg {
            shape_id: id.into(),
            refusal,
            detail: "refused".into(),
        }
    }

    #[tokio::test]
    async fn persisted_shapes_join_once_and_every_shape_is_owed() {
        let client = client();
        client.shapes().lock().await.subscribe(shape("app"));
        client
            .adopt_persisted_shapes(vec![shape("stored"), shape("app")])
            .await;
        client.adopt_persisted_shapes(vec![shape("late")]).await;
        client.owe_every_shape_subscribe().await;
        let mut due: Vec<String> = client
            .due_shape_subscribes(0)
            .await
            .into_iter()
            .map(|s| s.shape_id)
            .collect();
        due.sort();
        assert_eq!(due, vec!["app".to_string(), "stored".to_string()]);
        assert!(client.due_shape_subscribes(0).await.is_empty());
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
    async fn a_permanent_refusal_drops_the_shape_and_is_a_fault() {
        let client = client();
        client.shapes().lock().await.subscribe(shape("p"));
        let refused = reject("p", ShapeSnapshotRefusal::PolicyRefused);
        assert_eq!(
            client.handle_shape_snapshot_reject(&refused, 0).await,
            ShapeRejectOutcome::Dropped
        );
        assert!(!client.shapes().lock().await.is_subscribed("p"));
        assert!(matches!(
            client.sync_faults().await.as_slice(),
            [SyncFault::ShapeRefused { shape_id, .. }] if shape_id == "p"
        ));
    }

    #[tokio::test]
    async fn a_shape_limit_refusal_keeps_the_shape() {
        let client = client();
        client.shapes().lock().await.subscribe(shape("l"));
        let refused = reject("l", ShapeSnapshotRefusal::ShapeLimitReached);
        assert_eq!(
            client.handle_shape_snapshot_reject(&refused, 0).await,
            ShapeRejectOutcome::Held
        );
        assert!(client.shapes().lock().await.is_subscribed("l"));
        client.shape_subscribe_answered("l").await;
        assert!(client.sync_faults().await.is_empty());
    }
}
