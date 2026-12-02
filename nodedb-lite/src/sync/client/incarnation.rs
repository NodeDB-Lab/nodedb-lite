//! Collection incarnations Origin reports, and announce refusals.
//!
//! A collection's incarnation is the HLC of the put that created it on
//! Origin. Every `DeltaPushMsg` states it, and Origin refuses a delta whose
//! incarnation a drop and a same-name create replaced. Lite learns it from
//! each `CollectionSchema` frame Origin sends, keyed by collection name: one
//! sync session serves one tenant and one database.

use std::collections::HashMap;

use nodedb_types::hlc::Hlc;
use nodedb_types::sync::compensation::CompensationHint;
use nodedb_types::sync::wire::CollectionSchemaRejectMsg;

use super::announce::AnnounceTracker;
use super::state::SyncClient;
use super::status::SyncFault;

/// The constraint Origin names when a delta states an incarnation the
/// collection does not hold.
const COLLECTION_INCARNATION: &str = "collection_incarnation";

/// Whether a delta refusal says the delta's collection incarnation is stale.
pub(crate) fn is_incarnation_mismatch(hint: &CompensationHint) -> bool {
    matches!(hint, CompensationHint::Custom { constraint, .. } if constraint == COLLECTION_INCARNATION)
}

/// How an incarnation Origin reports relates to the one Lite holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IncarnationChange {
    /// Lite holds the same incarnation.
    Same,
    /// Lite holds no incarnation for the collection.
    Learned,
    /// Lite holds another incarnation: Origin dropped the collection and
    /// created it again. Local state built against `held` is stale.
    Replaced { held: Hlc },
}

impl SyncClient {
    /// Replace the held incarnations with the persisted ones.
    pub(crate) async fn load_incarnations(&self, held: HashMap<String, Hlc>) {
        *self.incarnations.lock().await = held;
    }

    /// The incarnation of `collection` Origin last reported, if any.
    pub async fn collection_incarnation(&self, collection: &str) -> Option<Hlc> {
        self.incarnations.lock().await.get(collection).copied()
    }

    /// Compare `reported` with the incarnation held for `collection`.
    pub(crate) async fn classify_incarnation(
        &self,
        collection: &str,
        reported: Hlc,
    ) -> IncarnationChange {
        match self.incarnations.lock().await.get(collection) {
            Some(held) if *held == reported => IncarnationChange::Same,
            Some(held) => IncarnationChange::Replaced { held: *held },
            None => IncarnationChange::Learned,
        }
    }

    /// Hold `incarnation` for `collection` and record Origin's answer. The
    /// collection's CRDT deltas go out from the next push tick.
    pub(crate) async fn adopt_incarnation(&self, collection: &str, incarnation: Hlc) {
        self.incarnations
            .lock()
            .await
            .insert(collection.to_string(), incarnation);
        self.announces.lock().await.record_answer(collection);
        self.faults.lock().await.clear_collection(collection);
    }

    /// Drop the incarnation held for `collection`. The next push tick
    /// announces the collection again to learn the current one.
    pub(crate) async fn forget_incarnation(&self, collection: &str) {
        self.incarnations.lock().await.remove(collection);
        self.announces.lock().await.forget(collection);
    }

    /// The incarnation of every collection whose CRDT deltas can go out:
    /// held, and answered by Origin in this session.
    pub(crate) async fn sendable_incarnations(&self) -> HashMap<String, Hlc> {
        let incarnations = self.incarnations.lock().await;
        let announces = self.announces.lock().await;
        incarnations
            .iter()
            .filter(|(collection, _)| announces.is_answered(collection))
            .map(|(collection, incarnation)| (collection.clone(), *incarnation))
            .collect()
    }

    /// Apply a `CollectionSchemaReject`.
    ///
    /// A retryable refusal announces the collection again after a capped
    /// backoff. A permanent one holds the collection's deltas and records a
    /// [`SyncFault::CollectionRefused`] for the application.
    pub(crate) async fn record_schema_reject(&self, reject: &CollectionSchemaRejectMsg) {
        if reject.refusal.is_retryable() {
            let wait_ms = self
                .announces
                .lock()
                .await
                .record_retryable(&reject.name, crate::runtime::now_millis());
            tracing::warn!(
                collection = %reject.name,
                refusal = ?reject.refusal,
                detail = %reject.detail,
                wait_ms,
                "Origin refused the collection announce for now; announcing again after backoff"
            );
            return;
        }
        self.announces.lock().await.record_permanent(&reject.name);
        self.faults
            .lock()
            .await
            .refuse_collection(&reject.name, reject.refusal, &reject.detail);
        tracing::error!(
            collection = %reject.name,
            refusal = ?reject.refusal,
            detail = %reject.detail,
            "Origin refused the collection announce; its deltas stay queued and unsent"
        );
    }

    /// Apply an announce answer whose body did not decode.
    ///
    /// The answer names no collection Lite can read. So every announce that
    /// awaits an answer counts as refused for now: it goes out again after
    /// its retry backoff, and Origin answers it again. A collection with an
    /// answer or a permanent refusal is unchanged. Returns the collections
    /// announced again.
    pub(crate) async fn record_undecodable_announce_answer(&self, now_ms: u64) -> Vec<String> {
        let mut announces = self.announces.lock().await;
        let awaiting = announces.awaiting_names();
        for collection in &awaiting {
            announces.record_retryable(collection, now_ms);
        }
        awaiting
    }

    /// The collection and incarnation an in-flight mutation was stamped with.
    pub(crate) async fn delta_target_incarnation(&self, mutation_id: u64) -> Option<(String, Hlc)> {
        self.delta_targets
            .lock()
            .await
            .get(&mutation_id)
            .map(|(collection, _, incarnation)| (collection.clone(), *incarnation))
    }

    /// Every fault the application must act on: permanent collection
    /// refusals, a refresh hint no token provider served, a wire mismatch.
    pub async fn sync_faults(&self) -> Vec<SyncFault> {
        self.faults.lock().await.all()
    }

    /// Access the per-session announce state.
    pub(crate) fn announces(&self) -> &tokio::sync::Mutex<AnnounceTracker> {
        &self.announces
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::wire::CollectionSchemaRefusal;

    use super::*;
    use crate::sync::client::SyncConfig;

    fn client() -> SyncClient {
        SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"))
    }

    #[tokio::test]
    async fn an_answer_makes_the_collection_sendable() {
        let client = client();
        let inc = Hlc::new(1_000, 1);
        assert_eq!(
            client.classify_incarnation("orders", inc).await,
            IncarnationChange::Learned
        );
        assert!(client.sendable_incarnations().await.is_empty());
        client.adopt_incarnation("orders", inc).await;
        assert_eq!(
            client.sendable_incarnations().await.get("orders"),
            Some(&inc)
        );
        assert_eq!(
            client.classify_incarnation("orders", inc).await,
            IncarnationChange::Same
        );
        assert_eq!(
            client
                .classify_incarnation("orders", Hlc::new(2_000, 0))
                .await,
            IncarnationChange::Replaced { held: inc }
        );
    }

    /// A persisted incarnation is held, but the deltas wait for this
    /// session's answer: Origin can have replaced the collection meanwhile.
    #[tokio::test]
    async fn a_loaded_incarnation_waits_for_the_session_answer() {
        let client = client();
        let inc = Hlc::new(1_000, 1);
        client
            .load_incarnations(HashMap::from([("orders".to_string(), inc)]))
            .await;
        assert_eq!(client.collection_incarnation("orders").await, Some(inc));
        assert!(client.sendable_incarnations().await.is_empty());
    }

    #[tokio::test]
    async fn a_permanent_refusal_is_a_fault_and_an_answer_clears_it() {
        let client = client();
        client
            .record_schema_reject(&CollectionSchemaRejectMsg {
                name: "orders".into(),
                refusal: CollectionSchemaRefusal::PermissionDenied,
                detail: "no read".into(),
            })
            .await;
        assert_eq!(
            client.sync_faults().await,
            vec![SyncFault::CollectionRefused {
                collection: "orders".into(),
                refusal: CollectionSchemaRefusal::PermissionDenied,
                detail: "no read".into(),
            }]
        );
        assert!(!client.announces().lock().await.is_due("orders", u64::MAX));

        client.adopt_incarnation("orders", Hlc::new(5, 0)).await;
        assert!(client.sync_faults().await.is_empty());
    }

    #[tokio::test]
    async fn a_retryable_refusal_is_no_fault() {
        let client = client();
        client.announces().lock().await.mark_sent("orders", 1);
        client
            .record_schema_reject(&CollectionSchemaRejectMsg {
                name: "orders".into(),
                refusal: CollectionSchemaRefusal::Unavailable,
                detail: "no leader".into(),
            })
            .await;
        assert!(client.sync_faults().await.is_empty());
        let now = crate::runtime::now_millis();
        let announces = client.announces().lock().await;
        assert!(!announces.is_due("orders", now));
        assert!(announces.is_due("orders", now + 60_000));
    }

    #[test]
    fn only_the_incarnation_constraint_is_a_mismatch() {
        assert!(is_incarnation_mismatch(&CompensationHint::Custom {
            constraint: COLLECTION_INCARNATION.into(),
            detail: String::new(),
        }));
        assert!(!is_incarnation_mismatch(&CompensationHint::Custom {
            constraint: "peer_id_collision".into(),
            detail: String::new(),
        }));
        assert!(!is_incarnation_mismatch(
            &CompensationHint::PermissionDenied
        ));
    }
}
