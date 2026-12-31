//! Delta push / ack / reject.

use std::collections::HashMap;

use nodedb_types::hlc::Hlc;
use nodedb_types::sync::wire::{DeltaAckMsg, DeltaPushMsg, DeltaRejectMsg};

use super::state::SyncClient;
use crate::engine::crdt::engine::PendingDelta;
use crate::sync::compensation::CompensationEvent;

impl SyncClient {
    /// Build DeltaPush messages from pending deltas.
    ///
    /// Respects the flow control window: returns at most `next_batch_size()`
    /// deltas. Each message includes a CRC32C checksum of the delta payload
    /// for integrity verification at Origin.
    ///
    /// `peer_id` is passed in rather than held on the client: it changes when
    /// a collision refusal rotates this replica's identity, and a delta pushed
    /// under the previous one is refused again.
    ///
    /// Each message states its collection's incarnation from `incarnations`.
    /// A delta whose collection has none there stays queued: Origin refuses
    /// a delta that states no incarnation, so it waits for the announce
    /// answer. Read `incarnations` before `pending`, so a delta queued
    /// before a recreated collection's local state was dropped never carries
    /// the new incarnation.
    pub async fn build_delta_pushes(
        &self,
        pending: &[PendingDelta],
        peer_id: u64,
        incarnations: &HashMap<String, Hlc>,
    ) -> Vec<DeltaPushMsg> {
        // A delta in flight awaits its ack. It goes out again only once the
        // stale-entry pass or a reconnect clears it from the window.
        let batch: Vec<(&PendingDelta, Hlc)> = {
            let flow = self.flow.lock().await;
            let batch_limit = flow.next_batch_size();
            pending
                .iter()
                .filter(|delta| !flow.is_in_flight(delta.mutation_id))
                .filter_map(|delta| {
                    incarnations
                        .get(&delta.collection)
                        .map(|incarnation| (delta, *incarnation))
                })
                .take(batch_limit)
                .collect()
        };
        if batch.is_empty() {
            return Vec::new();
        }

        let device_sent_ms = crate::runtime::now_millis_i64();

        // Remember what each in-flight mutation targets. A `DeltaRejectMsg`
        // carries only the mutation id, so without this the compensation event
        // reaches the application naming neither the collection nor the
        // document that was refused — leaving it unable to roll back, retry, or
        // prompt for the write that failed.
        {
            let mut targets = self.delta_targets.lock().await;
            for (delta, incarnation) in &batch {
                targets.insert(
                    delta.mutation_id,
                    (
                        delta.collection.clone(),
                        delta.document_id.clone(),
                        *incarnation,
                    ),
                );
            }
        }

        batch
            .into_iter()
            .map(|(delta, collection_incarnation)| DeltaPushMsg {
                collection: delta.collection.clone(),
                document_id: delta.document_id.clone(),
                checksum: crc32c::crc32c(&delta.delta_bytes),
                delta: delta.delta_bytes.clone(),
                peer_id,
                mutation_id: delta.mutation_id,
                // The interval the write named. Each pending delta covers one
                // row write, so deltas with different intervals never merge.
                valid_from_ms: delta.valid_from_ms,
                valid_until_ms: delta.valid_until_ms,
                // An interval-only delta carries no bytes. The flag tells
                // Origin to move the row's interval and keep its body.
                interval_only: delta.interval_only,
                device_sent_ms,
                // producer_id, epoch, and seq are overwritten with real producer/epoch/stable-seq in push_crdt_deltas.
                producer_id: 0,
                epoch: 0,
                seq: 0,
                // Lite does not derive delta-signing keys yet, so these carry
                // the wire's documented unsigned values: an all-zero signature
                // denotes an unsigned delta. Origin's `signing_required` gate
                // is what decides whether that is acceptable — Lite must not
                // fabricate a signature it cannot compute.
                device_id: 0,
                delta_signature: [0u8; 32],
                collection_incarnation,
            })
            .collect()
    }

    /// Record that deltas were pushed (update flow control in-flight tracking).
    pub async fn record_push(&self, mutation_ids: &[u64]) {
        let mut flow = self.flow.lock().await;
        flow.record_push(mutation_ids);
        self.metrics.record_push(mutation_ids.len() as u64);
    }

    /// Process a DeltaAck from Origin.
    pub async fn handle_delta_ack(&self, ack: &DeltaAckMsg) {
        // The mutation left the in-flight window; its target is no longer
        // needed to report a rejection against.
        self.delta_targets.lock().await.remove(&ack.mutation_id);

        let mut clock = self.clock.lock().await;
        clock.advance(0, ack.lsn); // peer 0 = Origin convention.
        drop(clock);

        let mut flow = self.flow.lock().await;
        if let Some(rtt_ms) = flow.record_ack(ack.mutation_id) {
            tracing::debug!(
                mutation_id = ack.mutation_id,
                lsn = ack.lsn,
                rtt_ms,
                batch_size = flow.current_batch_size(),
                "delta acknowledged"
            );
        } else {
            tracing::debug!(
                mutation_id = ack.mutation_id,
                lsn = ack.lsn,
                "delta acknowledged (no in-flight entry)"
            );
        }

        if let Some(skew_ms) = ack.clock_skew_warning_ms {
            tracing::warn!(
                mutation_id = ack.mutation_id,
                skew_ms,
                "Origin reports device clock skew exceeds tolerance"
            );
            self.metrics.record_clock_skew_warning();
        }
    }

    /// Process a DeltaReject from Origin.
    pub async fn handle_delta_reject(&self, reject: &DeltaRejectMsg) {
        tracing::warn!(
            mutation_id = reject.mutation_id,
            reason = %reject.reason,
            "delta rejected by Origin"
        );

        {
            let mut flow = self.flow.lock().await;
            flow.record_reject(reject.mutation_id);
        }
        self.metrics.record_reject();

        let (collection, document_id, _) = self
            .delta_targets
            .lock()
            .await
            .remove(&reject.mutation_id)
            .unwrap_or_default();

        if let Some(hint) = &reject.compensation {
            use nodedb_types::sync::compensation::CompensationHint;
            let is_conflict = match hint {
                CompensationHint::UniqueViolation { .. }
                | CompensationHint::ForeignKeyMissing { .. }
                | CompensationHint::SchemaViolation { .. } => true,
                // A refusal the server cannot resolve for us is a conflict with
                // another replica as much as a UNIQUE violation is; counting it
                // is what makes a replica stuck on a collision visible.
                CompensationHint::Custom { .. } => true,
                _ => false,
            };
            if is_conflict {
                self.metrics.record_conflict(&reject.reason);
            }

            self.compensation.dispatch(CompensationEvent {
                engine: nodedb_types::sync::wire::EngineKind::Crdt,
                mutation_id: reject.mutation_id,
                collection,
                document_id,
                hint: hint.clone(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::client::SyncConfig;
    use std::sync::Arc;

    fn make_config() -> SyncConfig {
        SyncConfig::new("wss://localhost:9090/sync", "test.jwt.token")
    }

    /// An incarnation for every collection the tests push to.
    fn known() -> HashMap<String, Hlc> {
        ["orders", "users", "test", "a"]
            .into_iter()
            .map(|name| (name.to_string(), Hlc::new(1_000, 0)))
            .collect()
    }

    /// Each delta states its collection's incarnation. A delta whose
    /// collection has no known incarnation stays queued.
    #[tokio::test]
    async fn a_delta_states_its_collection_incarnation_or_waits() {
        let client = SyncClient::new(make_config());
        let pending = vec![
            PendingDelta {
                mutation_id: 1,
                collection: "unknown".into(),
                document_id: "x".into(),
                delta_bytes: vec![1],
                seq: 0,
                valid_from_ms: None,
                valid_until_ms: None,
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
            PendingDelta {
                mutation_id: 2,
                collection: "orders".into(),
                document_id: "o1".into(),
                delta_bytes: vec![2],
                seq: 0,
                valid_from_ms: None,
                valid_until_ms: None,
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
        ];
        let incarnations = HashMap::from([("orders".to_string(), Hlc::new(7_000, 3))]);

        let msgs = client.build_delta_pushes(&pending, 42, &incarnations).await;
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].mutation_id, 2);
        assert_eq!(msgs[0].collection_incarnation, Hlc::new(7_000, 3));
        assert_eq!(
            client.delta_target_incarnation(2).await,
            Some(("orders".to_string(), Hlc::new(7_000, 3)))
        );
        assert_eq!(client.delta_target_incarnation(1).await, None);
    }

    #[tokio::test]
    async fn build_delta_pushes() {
        let client = SyncClient::new(make_config());
        let pending = vec![
            PendingDelta {
                mutation_id: 1,
                collection: "orders".into(),
                document_id: "o1".into(),
                delta_bytes: vec![1, 2, 3],
                seq: 0,
                valid_from_ms: Some(100),
                valid_until_ms: Some(200),
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
            PendingDelta {
                mutation_id: 2,
                collection: "users".into(),
                document_id: "u1".into(),
                delta_bytes: vec![4, 5, 6],
                seq: 0,
                valid_from_ms: None,
                valid_until_ms: None,
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
        ];

        let msgs = client.build_delta_pushes(&pending, 42, &known()).await;
        assert_eq!(msgs.len(), 2);
        assert_eq!(msgs[0].peer_id, 42);
        assert_eq!(msgs[0].mutation_id, 1);
        assert_eq!(msgs[1].collection, "users");
        assert!(msgs[0].device_sent_ms > 0);
        // Each push carries the interval of its own pending delta.
        assert_eq!(
            (msgs[0].valid_from_ms, msgs[0].valid_until_ms),
            (Some(100), Some(200))
        );
        assert_eq!(
            (msgs[1].valid_from_ms, msgs[1].valid_until_ms),
            (None, None)
        );
        assert!(!msgs[0].interval_only);
    }

    /// An interval-only pending delta pushes with no bytes, its bounds, and
    /// the interval-only flag.
    #[tokio::test]
    async fn an_interval_only_delta_pushes_its_flag() {
        let client = SyncClient::new(make_config());
        let pending = vec![PendingDelta {
            mutation_id: 3,
            collection: "orders".into(),
            document_id: "o1".into(),
            delta_bytes: Vec::new(),
            seq: 0,
            valid_from_ms: Some(100),
            valid_until_ms: Some(300),
            interval_only: true,
            history_ordinal: Some(7),
            local_intent: None,
        }];

        let msgs = client.build_delta_pushes(&pending, 42, &known()).await;
        assert_eq!(msgs.len(), 1);
        assert!(msgs[0].interval_only);
        assert!(msgs[0].delta.is_empty());
        assert_eq!(msgs[0].checksum, crc32c::crc32c(&[]));
        assert_eq!(
            (msgs[0].valid_from_ms, msgs[0].valid_until_ms),
            (Some(100), Some(300))
        );
    }

    #[tokio::test]
    async fn handle_delta_ack_advances_clock() {
        let client = SyncClient::new(make_config());
        client
            .handle_delta_ack(&DeltaAckMsg {
                mutation_id: 1,
                lsn: 42,
                clock_skew_warning_ms: None,
                applied_seq: 0,
                status: nodedb_types::sync::wire::AckStatus::Applied,
            })
            .await;

        let clock = client.clock().lock().await;
        assert_eq!(clock.get(0), 42); // peer 0 = Origin.
    }

    #[tokio::test]
    async fn handle_delta_reject_dispatches_compensation() {
        let client = SyncClient::new(make_config());

        let count = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let count_clone = count.clone();
        client.set_compensation_handler(Arc::new(move |_: CompensationEvent| {
            count_clone.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }));

        client
            .handle_delta_reject(&DeltaRejectMsg {
                mutation_id: 1,
                reason: "unique violation".into(),
                compensation: Some(
                    nodedb_types::sync::compensation::CompensationHint::UniqueViolation {
                        field: "email".into(),
                        conflicting_value: "a@b.com".into(),
                    },
                ),
            })
            .await;

        assert_eq!(count.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn delta_push_includes_crc32c() {
        let client = SyncClient::new(make_config());
        let delta_bytes = vec![1, 2, 3, 4, 5];
        let expected_crc = crc32c::crc32c(&delta_bytes);
        let pending = vec![PendingDelta {
            mutation_id: 1,
            collection: "test".into(),
            document_id: "d1".into(),
            delta_bytes,
            seq: 0,
            valid_from_ms: None,
            valid_until_ms: None,
            interval_only: false,
            history_ordinal: None,
            local_intent: None,
        }];
        let msgs = client.build_delta_pushes(&pending, 42, &known()).await;
        assert_eq!(msgs[0].checksum, expected_crc);
        assert_ne!(msgs[0].checksum, 0);
    }

    #[tokio::test]
    async fn flow_control_pauses_when_window_full() {
        let client = SyncClient::with_flow_control(
            make_config(),
            crate::sync::flow_control::FlowControlConfig {
                max_in_flight: 2,
                initial_batch_size: 10,
                ..Default::default()
            },
        );
        let pending = vec![
            PendingDelta {
                mutation_id: 1,
                collection: "a".into(),
                document_id: "d1".into(),
                delta_bytes: vec![1],
                seq: 0,
                valid_from_ms: None,
                valid_until_ms: None,
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
            PendingDelta {
                mutation_id: 2,
                collection: "a".into(),
                document_id: "d2".into(),
                delta_bytes: vec![2],
                seq: 0,
                valid_from_ms: None,
                valid_until_ms: None,
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
            PendingDelta {
                mutation_id: 3,
                collection: "a".into(),
                document_id: "d3".into(),
                delta_bytes: vec![3],
                seq: 0,
                valid_from_ms: None,
                valid_until_ms: None,
                interval_only: false,
                history_ordinal: None,
                local_intent: None,
            },
        ];

        let msgs = client.build_delta_pushes(&pending, 42, &known()).await;
        assert_eq!(msgs.len(), 2);

        client.record_push(&[1, 2]).await;

        let msgs = client.build_delta_pushes(&pending, 42, &known()).await;
        assert_eq!(msgs.len(), 0);

        client
            .handle_delta_ack(&DeltaAckMsg {
                mutation_id: 1,
                lsn: 10,
                clock_skew_warning_ms: None,
                applied_seq: 0,
                status: nodedb_types::sync::wire::AckStatus::Applied,
            })
            .await;
        let msgs = client.build_delta_pushes(&pending, 42, &known()).await;
        assert_eq!(msgs.len(), 1);
    }
}
