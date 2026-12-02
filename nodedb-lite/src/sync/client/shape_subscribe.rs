//! Shape subscriptions Origin holds for the session.
//!
//! Origin registers a session's shapes only through `ShapeSubscribe`, and
//! a reconnect is a new session. So every connect owes Origin a subscribe of
//! every shape, after the handshake ack and its purge frames. The persisted
//! shape set is the source: a restart re-subscribes it.
//!
//! Origin answers a subscribe with a `ShapeSnapshot` or a
//! `ShapeSnapshotReject`. `shape_reject` applies the reject by its class.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::Ordering;

use nodedb_types::sync::shape::ShapeDefinition;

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
    /// Shapes whose subscribe went out and that Origin has not answered yet.
    awaiting: BTreeSet<String>,
}

impl ShapeSubscribeQueue {
    /// Owe the subscribe of `shape_id` again after its backoff, counted
    /// from `now_ms`. Returns the wait in milliseconds.
    pub(super) fn owe_after_backoff(&mut self, shape_id: &str, now_ms: u64) -> u64 {
        let attempts = self.attempts.entry(shape_id.to_string()).or_insert(0);
        let wait_ms = backoff_ms(*attempts);
        *attempts = attempts.saturating_add(1);
        self.awaiting.remove(shape_id);
        self.owed
            .insert(shape_id.to_string(), now_ms.saturating_add(wait_ms));
        wait_ms
    }

    /// Whether the subscribe of `shape_id` went out and awaits Origin's
    /// answer.
    pub(super) fn is_awaiting(&self, shape_id: &str) -> bool {
        self.awaiting.contains(shape_id)
    }

    /// Stop awaiting the subscribe of `shape_id`. An owed subscribe of it
    /// stays owed.
    pub(super) fn release(&mut self, shape_id: &str) {
        self.attempts.remove(shape_id);
        self.awaiting.remove(shape_id);
    }

    /// Stop awaiting every subscribe that awaits an answer. Returns the
    /// shapes released, sorted.
    pub(super) fn release_unanswered(&mut self) -> Vec<String> {
        let awaiting: Vec<String> = std::mem::take(&mut self.awaiting).into_iter().collect();
        for shape_id in &awaiting {
            self.attempts.remove(shape_id);
        }
        awaiting
    }
}

/// The wait before retry number `attempts` of one shape's snapshot read, in
/// milliseconds. A shape resync waits the same.
pub(super) fn backoff_ms(attempts: u32) -> u64 {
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
        queue.awaiting.clear();
    }

    /// Take the owed subscribes due at `now_ms` whose shape is still held.
    /// Each one returned awaits Origin's answer.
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
        let held: Vec<ShapeDefinition> = {
            let shapes = self.shapes.lock().await;
            due.iter()
                .filter_map(|id| shapes.get(id).map(|sub| sub.definition.clone()))
                .collect()
        };
        let mut queue = self.shape_subscribes.lock().await;
        for shape in &held {
            queue.awaiting.insert(shape.shape_id.clone());
        }
        held
    }

    /// Owe `shapes` again, due now: their subscribe did not go out.
    pub(crate) async fn reowe_shape_subscribes(&self, shapes: &[ShapeDefinition]) {
        let mut queue = self.shape_subscribes.lock().await;
        for shape in shapes {
            queue.awaiting.remove(&shape.shape_id);
            queue.owed.insert(shape.shape_id.clone(), 0);
        }
    }

    /// Origin answered the subscribe of `shape_id` with a snapshot.
    pub(crate) async fn shape_subscribe_answered(&self, shape_id: &str) {
        let mut queue = self.shape_subscribes.lock().await;
        queue.attempts.remove(shape_id);
        queue.awaiting.remove(shape_id);
        drop(queue);
        self.faults.lock().await.clear_shape(shape_id);
    }

    /// Apply a subscribe answer whose body did not decode.
    ///
    /// The answer names no shape Lite can read. So every subscribe that
    /// awaits an answer counts as refused for now: it is owed again after
    /// its backoff, and Origin answers it again. Returns the shapes owed
    /// again, sorted.
    pub(crate) async fn record_undecodable_shape_answer(&self, now_ms: u64) -> Vec<String> {
        let mut queue = self.shape_subscribes.lock().await;
        let awaiting: Vec<String> = std::mem::take(&mut queue.awaiting).into_iter().collect();
        for shape_id in &awaiting {
            queue.owe_after_backoff(shape_id, now_ms);
        }
        awaiting
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::shape::ShapeType;

    use super::*;
    use crate::sync::client::SyncConfig;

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
    async fn an_undecodable_answer_owes_every_unanswered_subscribe_again() {
        let client = client();
        for id in ["answered", "pending"] {
            client.shapes().lock().await.subscribe(shape(id));
        }
        client.owe_every_shape_subscribe().await;
        assert_eq!(client.due_shape_subscribes(0).await.len(), 2);
        client.shape_subscribe_answered("answered").await;

        assert_eq!(
            client.record_undecodable_shape_answer(1_000).await,
            vec!["pending".to_string()]
        );
        assert!(client.due_shape_subscribes(1_100).await.is_empty());
        let due: Vec<String> = client
            .due_shape_subscribes(1_200)
            .await
            .into_iter()
            .map(|s| s.shape_id)
            .collect();
        assert_eq!(due, vec!["pending".to_string()]);
        assert!(client.sync_faults().await.is_empty());
    }
}
