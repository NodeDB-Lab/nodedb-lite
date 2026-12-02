//! Receive-path handlers: shape snapshot/delta, clock sync, sequence gap detection, resync.

use nodedb_types::sync::wire::{
    ArrayAckMsg, ArrayCatchupRequestMsg, CollectionResyncMsg, ResyncReason, ResyncRequestMsg,
    ShapeDeltaMsg, ShapeSnapshotMsg, VectorClockSyncMsg,
};

use super::state::SyncClient;

impl SyncClient {
    /// Process a ShapeSnapshot from Origin.
    ///
    /// Marks the shape as snapshot-loaded and re-bases the sequence tracker
    /// so that gap detection restarts from the snapshot LSN rather than any
    /// stale watermark from before the resync. The snapshot answers the
    /// shape's resync, so a later gap on the shape asks for another.
    pub async fn handle_shape_snapshot(&self, msg: &ShapeSnapshotMsg) {
        let mut shapes = self.shapes.lock().await;
        shapes.mark_snapshot_loaded(&msg.shape_id, msg.snapshot_lsn);
        drop(shapes);

        // Re-base the per-shape LSN tracker at the snapshot watermark so the
        // gap detector does not immediately fire again after the resync.
        self.last_seen_lsn
            .lock()
            .await
            .insert(msg.shape_id.clone(), msg.snapshot_lsn);

        self.resyncs.lock().await.answered(&msg.shape_id);

        tracing::info!(
            shape_id = %msg.shape_id,
            lsn = msg.snapshot_lsn,
            doc_count = msg.doc_count,
            "shape snapshot received"
        );
    }

    /// Process a collection resync from Origin.
    ///
    /// The resync is a snapshot of every shape it names, at one LSN. Each of
    /// them is marked snapshot-loaded and re-based at that LSN, as a shape
    /// snapshot does. It answers the resync each of them holds.
    pub async fn handle_collection_resync(&self, msg: &CollectionResyncMsg) {
        let mut shapes = self.shapes.lock().await;
        for shape_id in &msg.shape_ids {
            shapes.mark_snapshot_loaded(shape_id, msg.snapshot_lsn);
        }
        drop(shapes);

        let mut last_seen = self.last_seen_lsn.lock().await;
        for shape_id in &msg.shape_ids {
            last_seen.insert(shape_id.clone(), msg.snapshot_lsn);
        }
        drop(last_seen);

        let mut resyncs = self.resyncs.lock().await;
        for shape_id in &msg.shape_ids {
            resyncs.answered(shape_id);
        }
        drop(resyncs);

        tracing::info!(
            collection = %msg.collection,
            shapes = msg.shape_ids.len(),
            lsn = msg.snapshot_lsn,
            doc_count = msg.doc_count,
            "collection resync received"
        );
    }

    /// Process a ShapeDelta from Origin.
    pub async fn handle_shape_delta(&self, msg: &ShapeDeltaMsg) {
        let mut shapes = self.shapes.lock().await;
        shapes.advance_lsn(&msg.shape_id, msg.lsn);
        tracing::debug!(
            shape_id = %msg.shape_id,
            collection = %msg.collection,
            doc_id = %msg.document_id,
            lsn = msg.lsn,
            "shape delta received"
        );
    }

    /// Process a VectorClockSync from Origin.
    pub async fn handle_clock_sync(&self, msg: &VectorClockSyncMsg) {
        let mut clock = self.clock.lock().await;
        for (peer_hex, &counter) in &msg.clocks {
            if let Ok(peer_id) = u64::from_str_radix(peer_hex, 16) {
                clock.advance(peer_id, counter);
            }
        }
    }

    /// Check an incoming ShapeDelta for sequence gaps.
    ///
    /// For each shape, we track the last LSN received. If the incoming LSN
    /// is not contiguous (gap > 1), this indicates missing deltas in the stream.
    /// A gap owes Origin a resync of the shape, and returns the request. A
    /// shape that holds a resync asks for no second one, and returns `None`.
    pub async fn check_sequence_gap(&self, shape_id: &str, lsn: u64) -> Option<ResyncRequestMsg> {
        if self.resyncs.lock().await.holds(shape_id) {
            return None;
        }

        let mut tracker = self.last_seen_lsn.lock().await;
        if let Some(&last_lsn) = tracker.get(shape_id)
            && lsn > last_lsn + 1
        {
            tracing::warn!(
                shape_id,
                expected = last_lsn + 1,
                received = lsn,
                "sequence gap detected in incoming delta stream"
            );
            tracker.insert(shape_id.to_string(), lsn);
            drop(tracker);

            let request = ResyncRequestMsg {
                reason: ResyncReason::SequenceGap {
                    expected: last_lsn + 1,
                    received: lsn,
                },
                from_mutation_id: last_lsn + 1,
                collection: String::new(),
                shape_id: shape_id.to_string(),
            };
            self.resyncs.lock().await.request(request.clone());
            return Some(request);
        }
        tracker.insert(shape_id.to_string(), lsn);
        None
    }

    /// Ask Origin for the whole collection of `msg` after its delta failed to import.
    ///
    /// The delta counts as missing. Its LSN does not advance the shape, and
    /// the gap tracker steps back before it. So the next delta of the shape
    /// shows a gap when the shape already holds a resync. Returns whether
    /// this call queued the request.
    pub async fn request_import_resync(&self, msg: &ShapeDeltaMsg) -> bool {
        {
            let mut tracker = self.last_seen_lsn.lock().await;
            if tracker.get(&msg.shape_id) == Some(&msg.lsn) {
                tracker.insert(msg.shape_id.clone(), msg.lsn.saturating_sub(1));
            }
        }
        self.resyncs.lock().await.request(ResyncRequestMsg {
            reason: ResyncReason::CorruptedState,
            from_mutation_id: 0,
            collection: msg.collection.clone(),
            shape_id: msg.shape_id.clone(),
        })
    }

    /// Apply a shape answer whose body did not decode to the resyncs.
    ///
    /// The answer names no shape Lite can read, and it can answer a resync.
    /// So every resync that awaits an answer is owed again after the
    /// backoff a refused subscribe waits. Returns the shapes owed again,
    /// sorted.
    pub(crate) async fn record_undecodable_resync_answer(&self, now_ms: u64) -> Vec<String> {
        self.resyncs.lock().await.reowe_unanswered(now_ms)
    }

    /// Reset sequence tracking state on reconnect.
    pub async fn reset_sequence_tracking(&self) {
        self.last_seen_lsn.lock().await.clear();
        self.resyncs.lock().await.clear();
    }

    /// Owe Origin `msg`, due now. It replaces any resync its shape holds.
    pub async fn set_pending_resync(&self, msg: ResyncRequestMsg) {
        self.resyncs.lock().await.owe(msg);
    }

    /// Take one owed resync due now. It awaits Origin's answer. The push
    /// loop takes every due one through `due_resyncs`.
    pub async fn take_pending_resync(&self) -> Option<ResyncRequestMsg> {
        let mut resyncs = self.resyncs.lock().await;
        let mut due = resyncs.take_due(crate::runtime::now_millis()).into_iter();
        let first = due.next();
        let rest: Vec<ResyncRequestMsg> = due.collect();
        resyncs.reowe(&rest);
        first
    }

    /// Take every owed resync due at `now_ms`. Each one awaits Origin's
    /// answer.
    pub(crate) async fn due_resyncs(&self, now_ms: u64) -> Vec<ResyncRequestMsg> {
        self.resyncs.lock().await.take_due(now_ms)
    }

    /// Owe `requests` again, due now: they did not go out.
    pub(crate) async fn reowe_resyncs(&self, requests: &[ResyncRequestMsg]) {
        self.resyncs.lock().await.reowe(requests);
    }

    /// Merge an `ArrayAck` into the pending-ack map.
    ///
    /// Per-array, only the ack with the highest HLC is kept — `ack_hlc_bytes` is
    /// stored in the same 18-byte big-endian layout used by `nodedb_array::sync::Hlc`,
    /// so byte-wise comparison gives the correct temporal ordering. This means no
    /// ack is silently lost: if two acks arrive for the same array before the push
    /// loop drains them, the one with the higher frontier is retained, which is
    /// exactly what Origin needs to advance its GC cursor.
    pub async fn set_pending_array_ack(&self, msg: ArrayAckMsg) {
        let mut map = self.pending_array_ack.lock().await;
        let entry = map.entry(msg.array.clone()).or_insert_with(|| msg.clone());
        if msg.ack_hlc_bytes > entry.ack_hlc_bytes {
            *entry = msg;
        }
    }

    /// Drain all pending `ArrayAck`s (consumed by the push loop).
    ///
    /// Returns all per-array acks accumulated since the last drain.  The map is
    /// cleared so new acks can accumulate for the next tick.
    pub async fn drain_pending_array_acks(&self) -> Vec<ArrayAckMsg> {
        let mut map = self.pending_array_ack.lock().await;
        if map.is_empty() {
            return Vec::new();
        }
        let drained: Vec<ArrayAckMsg> = map.drain().map(|(_, v)| v).collect();
        drained
    }

    /// Replace every pending `ArrayCatchupRequest` with `requests`.
    ///
    /// Called once per session after the handshake: the new round supersedes
    /// any request the previous session did not send.
    pub async fn reset_array_catchups(&self, requests: Vec<ArrayCatchupRequestMsg>) {
        let mut map = self.pending_array_catchups.lock().await;
        map.clear();
        map.extend(requests.into_iter().map(|r| (r.array.clone(), r)));
    }

    /// Queue an `ArrayCatchupRequest` for the next push tick, replacing an
    /// unsent request for the same array.
    pub async fn queue_array_catchup(&self, request: ArrayCatchupRequestMsg) {
        self.pending_array_catchups
            .lock()
            .await
            .insert(request.array.clone(), request);
    }

    /// Drain every pending `ArrayCatchupRequest` in array-name order
    /// (consumed by the push loop).
    pub async fn drain_array_catchups(&self) -> Vec<ArrayCatchupRequestMsg> {
        std::mem::take(&mut *self.pending_array_catchups.lock().await)
            .into_values()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::client::SyncConfig;

    fn make_config() -> SyncConfig {
        SyncConfig::new("wss://localhost:9090/sync", "test.jwt.token")
    }

    #[tokio::test]
    async fn shape_snapshot_updates_manager() {
        let client = SyncClient::new(make_config());
        {
            let mut shapes = client.shapes().lock().await;
            shapes.subscribe(nodedb_types::sync::shape::ShapeDefinition {
                shape_id: "s1".into(),
                tenant_id: 1,
                shape_type: nodedb_types::sync::shape::ShapeType::Vector {
                    collection: "vecs".into(),
                    field_name: None,
                },
                description: "test".into(),
                field_filter: vec![],
            });
        }

        client
            .handle_shape_snapshot(&ShapeSnapshotMsg {
                shape_id: "s1".into(),
                data: Vec::new(),
                snapshot_lsn: 100,
                doc_count: 50,
            })
            .await;

        let shapes = client.shapes().lock().await;
        let sub = shapes.get("s1").unwrap();
        assert!(sub.snapshot_loaded);
        assert_eq!(sub.last_lsn, 100);
    }

    #[tokio::test]
    async fn sequence_gap_detection_no_gap() {
        let client = SyncClient::new(make_config());
        assert!(client.check_sequence_gap("s1", 1).await.is_none());
        assert!(client.check_sequence_gap("s1", 2).await.is_none());
        assert!(client.check_sequence_gap("s1", 3).await.is_none());
    }

    #[tokio::test]
    async fn sequence_gap_detection_with_gap() {
        let client = SyncClient::new(make_config());
        assert!(client.check_sequence_gap("s1", 1).await.is_none());
        let resync = client.check_sequence_gap("s1", 5).await;
        assert!(resync.is_some());
        let msg = resync.unwrap();
        assert_eq!(msg.from_mutation_id, 2);
        assert!(matches!(
            msg.reason,
            ResyncReason::SequenceGap {
                expected: 2,
                received: 5
            }
        ));
    }

    #[tokio::test]
    async fn sequence_gap_only_one_resync_per_connection() {
        let client = SyncClient::new(make_config());
        assert!(client.check_sequence_gap("s1", 1).await.is_none());
        assert!(client.check_sequence_gap("s1", 10).await.is_some());
        assert!(client.check_sequence_gap("s1", 20).await.is_none());
    }

    #[tokio::test]
    async fn an_undecodable_answer_owes_the_unanswered_resync_again_after_backoff() {
        let client = SyncClient::new(make_config());
        assert!(client.check_sequence_gap("s1", 1).await.is_none());
        assert!(client.check_sequence_gap("s1", 5).await.is_some());
        let sent = client.due_resyncs(1_000).await;
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].shape_id, "s1");
        // The resync awaits its answer, so a second gap asks for nothing.
        assert!(client.check_sequence_gap("s1", 9).await.is_none());

        assert_eq!(
            client.record_undecodable_resync_answer(1_000).await,
            vec!["s1".to_string()]
        );
        assert!(client.due_resyncs(1_100).await.is_empty());
        let again = client.due_resyncs(1_200).await;
        assert_eq!(again.len(), 1);
        assert_eq!(again[0].from_mutation_id, sent[0].from_mutation_id);

        // The snapshot answers the resync: the next gap asks for another.
        client
            .handle_shape_snapshot(&ShapeSnapshotMsg {
                shape_id: "s1".into(),
                data: Vec::new(),
                snapshot_lsn: 20,
                doc_count: 0,
            })
            .await;
        assert!(client.check_sequence_gap("s1", 25).await.is_some());
    }

    #[tokio::test]
    async fn array_catchup_queue_keeps_one_request_per_array_in_name_order() {
        use nodedb_types::sync::wire::ArrayCatchupRequestMsg;
        let req = |array: &str, byte: u8, request_id: u64| ArrayCatchupRequestMsg {
            array: array.into(),
            from_hlc_bytes: [byte; 18],
            request_id,
        };
        let client = SyncClient::new(make_config());

        client.queue_array_catchup(req("stale", 1, 1)).await;
        client
            .reset_array_catchups(vec![req("b", 2, 2), req("a", 3, 3)])
            .await;
        client.queue_array_catchup(req("b", 0, 4)).await;

        let drained = client.drain_array_catchups().await;
        assert_eq!(drained, vec![req("a", 3, 3), req("b", 0, 4)]);
        assert!(client.drain_array_catchups().await.is_empty());
    }

    #[tokio::test]
    async fn array_ack_merge_keeps_highest_hlc() {
        let client = SyncClient::new(make_config());

        // Lower HLC bytes first.
        let lower = ArrayAckMsg {
            array: "arr1".into(),
            replica_id: 1,
            ack_hlc_bytes: [0x00; 18],
            applied_seq: 0,
            status: nodedb_types::sync::wire::AckStatus::Applied,
        };
        let higher = ArrayAckMsg {
            array: "arr1".into(),
            replica_id: 1,
            ack_hlc_bytes: [0xFF; 18],
            applied_seq: 0,
            status: nodedb_types::sync::wire::AckStatus::Applied,
        };

        client.set_pending_array_ack(lower).await;
        client.set_pending_array_ack(higher.clone()).await;

        let drained = client.drain_pending_array_acks().await;
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].ack_hlc_bytes, higher.ack_hlc_bytes);
    }

    #[tokio::test]
    async fn array_ack_merge_keeps_higher_over_lower() {
        let client = SyncClient::new(make_config());

        // Insert higher first, then lower — should still keep higher.
        let mut higher_bytes = [0x00u8; 18];
        higher_bytes[0] = 0x10;
        let mut lower_bytes = [0x00u8; 18];
        lower_bytes[0] = 0x01;

        client
            .set_pending_array_ack(ArrayAckMsg {
                array: "arr2".into(),
                replica_id: 1,
                ack_hlc_bytes: higher_bytes,
                applied_seq: 0,
                status: nodedb_types::sync::wire::AckStatus::Applied,
            })
            .await;
        client
            .set_pending_array_ack(ArrayAckMsg {
                array: "arr2".into(),
                replica_id: 1,
                ack_hlc_bytes: lower_bytes,
                applied_seq: 0,
                status: nodedb_types::sync::wire::AckStatus::Applied,
            })
            .await;

        let drained = client.drain_pending_array_acks().await;
        assert_eq!(drained.len(), 1);
        assert_eq!(drained[0].ack_hlc_bytes, higher_bytes);
    }

    #[tokio::test]
    async fn array_ack_merge_separate_arrays_both_drained() {
        let client = SyncClient::new(make_config());

        client
            .set_pending_array_ack(ArrayAckMsg {
                array: "arr_a".into(),
                replica_id: 1,
                ack_hlc_bytes: [0x01; 18],
                applied_seq: 0,
                status: nodedb_types::sync::wire::AckStatus::Applied,
            })
            .await;
        client
            .set_pending_array_ack(ArrayAckMsg {
                array: "arr_b".into(),
                replica_id: 1,
                ack_hlc_bytes: [0x02; 18],
                applied_seq: 0,
                status: nodedb_types::sync::wire::AckStatus::Applied,
            })
            .await;

        let mut drained = client.drain_pending_array_acks().await;
        drained.sort_by(|a, b| a.array.cmp(&b.array));
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].array, "arr_a");
        assert_eq!(drained[1].array, "arr_b");
    }

    #[tokio::test]
    async fn reset_sequence_tracking_clears_state() {
        let client = SyncClient::new(make_config());
        assert!(client.check_sequence_gap("s1", 1).await.is_none());
        assert!(client.check_sequence_gap("s1", 10).await.is_some());

        client.reset_sequence_tracking().await;

        assert!(client.check_sequence_gap("s1", 1).await.is_none());
        assert!(client.check_sequence_gap("s1", 5).await.is_some());
    }
}
