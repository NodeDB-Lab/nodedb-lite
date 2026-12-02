// SPDX-License-Identifier: Apache-2.0

use std::sync::{Arc, atomic::Ordering};

use nodedb_types::Namespace;

use super::{
    PendingStamp, StreamSeqTracker,
    codec::{self, Frontier},
    pending::PendingRetirement,
    test_storage::ControlledStorage,
};
use crate::{error::LiteError, storage::engine::StorageEngine};

const STREAM: u64 = 42;
const PENDING: Namespace = Namespace::VectorInsertPending;
const KEY: &[u8] = b"entry";

fn payload(seq: u64) -> Vec<u8> {
    let mut bytes = b"row".to_vec();
    bytes.extend_from_slice(&seq.to_be_bytes());
    bytes
}

fn decode_seq(bytes: &[u8]) -> Result<u64, LiteError> {
    let bytes = bytes
        .get(3..)
        .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
        .ok_or_else(|| LiteError::Serialization {
            detail: "invalid test pending entry".into(),
        })?;
    Ok(u64::from_be_bytes(bytes))
}

async fn setup() -> (
    Arc<ControlledStorage>,
    Arc<StreamSeqTracker<ControlledStorage>>,
) {
    let storage = ControlledStorage::new().await;
    storage.put(PENDING, KEY, &payload(0)).await.unwrap();
    let tracker = Arc::new(StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap());
    (storage, tracker)
}

async fn stamp(tracker: &StreamSeqTracker<ControlledStorage>) -> Result<PendingStamp, LiteError> {
    tracker
        .stamp_pending(
            STREAM,
            PENDING,
            KEY.to_vec(),
            |seq| Ok(payload(seq)),
            decode_seq,
        )
        .await
}

async fn retire(
    tracker: &StreamSeqTracker<ControlledStorage>,
) -> Result<PendingRetirement, LiteError> {
    tracker
        .retire_pending(STREAM, 1, PENDING, KEY.to_vec(), payload(1), 1)
        .await
}

#[tokio::test]
async fn stamp_and_terminal_ack_commit_frontier_with_pending_entry() {
    let (storage, tracker) = setup().await;
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Ready(1));
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(1)));
    assert_eq!(tracker.last_assigned(STREAM).await, 1);
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Ready(1));
    assert_eq!(tracker.last_assigned(STREAM).await, 1);
    assert_eq!(retire(&tracker).await.unwrap(), PendingRetirement::Removed);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), None);
    assert_eq!(tracker.last_acked(STREAM).await, 1);
    assert_eq!(
        retire(&tracker).await.unwrap(),
        PendingRetirement::AlreadyAbsent
    );
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Retired);
    let reopened = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    assert_eq!(reopened.last_assigned(STREAM).await, 1);
    assert_eq!(reopened.last_acked(STREAM).await, 1);
}

#[tokio::test]
async fn rejected_stamp_preserves_prior_frontier_and_unstamped_entry() {
    let (storage, tracker) = setup().await;
    storage.mode.store(1, Ordering::SeqCst);
    assert!(stamp(&tracker).await.is_err());
    assert_eq!(tracker.last_assigned(STREAM).await, 0);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(0)));
    assert_eq!(
        storage
            .get(Namespace::Meta, &codec::key(STREAM))
            .await
            .unwrap(),
        None
    );
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Ready(1));
}

#[tokio::test]
async fn completed_stamp_error_reconciles_both_durable_records() {
    let (storage, tracker) = setup().await;
    storage.mode.store(2, Ordering::SeqCst);
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Ready(1));
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(1)));
    assert_eq!(tracker.last_assigned(STREAM).await, 1);
    storage.mode.store(2, Ordering::SeqCst);
    assert_eq!(retire(&tracker).await.unwrap(), PendingRetirement::Removed);
    assert_eq!(tracker.last_acked(STREAM).await, 1);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), None);
}

#[tokio::test]
async fn rejected_terminal_ack_retains_pending_and_prior_ack_frontier() {
    let (storage, tracker) = setup().await;
    stamp(&tracker).await.unwrap();
    storage.mode.store(1, Ordering::SeqCst);
    assert!(retire(&tracker).await.is_err());
    assert_eq!(tracker.last_acked(STREAM).await, 0);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(1)));
    assert_eq!(retire(&tracker).await.unwrap(), PendingRetirement::Removed);
}

#[tokio::test]
async fn unreadable_stamp_outcome_fences_stream_until_reopen() {
    let (storage, tracker) = setup().await;
    storage.mode.store(3, Ordering::SeqCst);
    assert!(
        stamp(&tracker)
            .await
            .unwrap_err()
            .to_string()
            .contains("unresolved")
    );
    storage.unreadable.store(false, Ordering::SeqCst);
    assert!(
        tracker
            .next_seq(STREAM)
            .await
            .unwrap_err()
            .to_string()
            .contains("Close and reopen")
    );
    assert!(tracker.record_ack(STREAM, 1).await.is_err());
    assert_eq!(tracker.last_assigned(STREAM).await, 0);
    let reopened = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    assert_eq!(reopened.last_assigned(STREAM).await, 1);
    assert_eq!(stamp(&reopened).await.unwrap(), PendingStamp::Ready(1));
}

#[tokio::test]
async fn contradictory_stamp_records_fence_stream_without_guessing() {
    let (storage, tracker) = setup().await;
    storage.mode.store(5, Ordering::SeqCst);
    assert!(
        stamp(&tracker)
            .await
            .unwrap_err()
            .to_string()
            .contains("neither complete outcome")
    );
    assert!(stamp(&tracker).await.is_err());
    assert_eq!(tracker.last_assigned(STREAM).await, 0);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(0)));
}

#[tokio::test]
async fn cancelled_stamp_keeps_owned_write_and_reuses_persisted_sequence() {
    let (storage, tracker) = setup().await;
    storage.mode.store(4, Ordering::SeqCst);
    let caller = {
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move { stamp(&tracker).await })
    };
    storage.entered.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    storage.release.notify_one();
    // The second call waits for owned admission, then refreshes its stale drain.
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Ready(1));
    assert_eq!(tracker.last_assigned(STREAM).await, 1);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(1)));
}

#[tokio::test]
async fn cancelled_retirement_cannot_resurrect_pending_entry() {
    let (storage, tracker) = setup().await;
    stamp(&tracker).await.unwrap();
    storage.mode.store(4, Ordering::SeqCst);
    let caller = {
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move { retire(&tracker).await })
    };
    storage.entered.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    storage.release.notify_one();
    assert_eq!(stamp(&tracker).await.unwrap(), PendingStamp::Retired);
    assert_eq!(tracker.last_acked(STREAM).await, 1);
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), None);
}

#[tokio::test]
async fn nonconsuming_ack_and_changed_identity_preserve_pending_bytes() {
    let (storage, tracker) = setup().await;
    stamp(&tracker).await.unwrap();
    assert!(
        tracker
            .retire_pending(STREAM, 0, PENDING, KEY.to_vec(), payload(1), 1)
            .await
            .is_err()
    );
    assert!(
        tracker
            .retire_pending(STREAM, 1, PENDING, KEY.to_vec(), b"other".to_vec(), 1)
            .await
            .is_err()
    );
    let error = tracker
        .stamp_pending(
            STREAM,
            PENDING,
            KEY.to_vec(),
            |seq| {
                let mut bytes = payload(seq);
                bytes[0] = b'X';
                Ok(bytes)
            },
            decode_seq,
        )
        .await
        .unwrap_err();
    assert!(error.to_string().contains("changed"));
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(1)));
    assert_eq!(tracker.last_acked(STREAM).await, 0);
}

#[tokio::test]
async fn concurrent_terminal_ack_and_stale_stamp_preserve_exact_outcome() {
    let (storage, tracker) = setup().await;
    stamp(&tracker).await.unwrap();
    let (acked, stamped) = tokio::join!(retire(&tracker), stamp(&tracker));
    assert_eq!(acked.unwrap(), PendingRetirement::Removed);
    assert!(matches!(
        stamped.unwrap(),
        PendingStamp::Ready(1) | PendingStamp::Retired
    ));
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), None);
    assert_eq!(tracker.last_acked(STREAM).await, 1);
}

#[tokio::test]
async fn concurrent_frontier_writes_never_regress_assignment_or_ack() {
    let (storage, tracker) = setup().await;
    assert_eq!(tracker.next_seq(STREAM).await.unwrap(), 1);
    let (acked, assigned) = tokio::join!(tracker.record_ack(STREAM, 1), tracker.next_seq(STREAM));
    acked.unwrap();
    assert_eq!(assigned.unwrap(), 2);
    let reopened = StreamSeqTracker::load(storage).await.unwrap();
    assert_eq!(reopened.last_assigned(STREAM).await, 2);
    assert_eq!(reopened.last_acked(STREAM).await, 1);
}

#[tokio::test]
async fn exhausted_sequence_counter_preserves_frontier_and_pending_bytes() {
    let storage = ControlledStorage::new().await;
    let encoded = codec::encode(Frontier {
        last_assigned: u64::MAX,
        last_acked: 0,
    });
    storage
        .put(Namespace::Meta, &codec::key(STREAM), &encoded)
        .await
        .unwrap();
    storage.put(PENDING, KEY, &payload(0)).await.unwrap();
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    assert!(tracker.next_seq(STREAM).await.is_err());
    assert!(stamp(&tracker).await.is_err());
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(0)));
    assert_eq!(
        storage
            .get(Namespace::Meta, &codec::key(STREAM))
            .await
            .unwrap(),
        Some(encoded)
    );
}

#[tokio::test]
async fn malformed_frontier_records_preserve_durable_bytes() {
    for (key, value) in [
        (b"sync.stream_seq:1".to_vec(), vec![0; 16]),
        (b"sync.stream_seq:000000000000000A".to_vec(), vec![0; 16]),
        (codec::key(STREAM), vec![0; 15]),
        (
            codec::key(STREAM),
            codec::encode(Frontier {
                last_assigned: 0,
                last_acked: 1,
            }),
        ),
    ] {
        let storage = ControlledStorage::new().await;
        storage.put(Namespace::Meta, &key, &value).await.unwrap();
        assert!(StreamSeqTracker::load(Arc::clone(&storage)).await.is_err());
        assert_eq!(
            storage.get(Namespace::Meta, &key).await.unwrap(),
            Some(value)
        );
    }
}

#[tokio::test]
async fn bounded_frontier_restore_crosses_page_boundary() {
    let storage = ControlledStorage::new().await;
    for id in 0..300 {
        storage
            .put(
                Namespace::Meta,
                &codec::key(id),
                &codec::encode(Frontier {
                    last_assigned: id,
                    last_acked: id / 2,
                }),
            )
            .await
            .unwrap();
    }
    let tracker = StreamSeqTracker::load(storage).await.unwrap();
    assert_eq!(tracker.last_assigned(299).await, 299);
    assert_eq!(tracker.last_acked(299).await, 149);
}

#[tokio::test]
async fn sealed_tracker_rejects_new_mutations_without_changing_bytes() {
    let (storage, tracker) = setup().await;
    tracker.seal();
    assert!(tracker.next_seq(STREAM).await.is_err());
    assert!(tracker.record_ack(STREAM, 1).await.is_err());
    assert!(stamp(&tracker).await.is_err());
    assert!(retire(&tracker).await.is_err());
    tracker.seal_and_drain().await;
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(0)));
    assert_eq!(
        storage
            .get(Namespace::Meta, &codec::key(STREAM))
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn shutdown_waits_for_cancelled_callers_owned_stamp() {
    let (storage, tracker) = setup().await;
    storage.mode.store(4, Ordering::SeqCst);
    let caller = {
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move { stamp(&tracker).await })
    };
    storage.entered.notified().await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    tracker.seal();
    let closing = {
        let tracker = Arc::clone(&tracker);
        tokio::spawn(async move { tracker.seal_and_drain().await })
    };
    tokio::task::yield_now().await;
    assert!(!closing.is_finished());
    assert!(tracker.next_seq(STREAM).await.is_err());
    storage.release.notify_one();
    closing.await.unwrap();
    assert_eq!(storage.get(PENDING, KEY).await.unwrap(), Some(payload(1)));
    assert_eq!(tracker.last_assigned(STREAM).await, 1);
}

#[tokio::test]
async fn interrupted_stamp_fences_stream_until_checked_reopen() {
    for (mode, durable_seq) in [(6, 0), (7, 1)] {
        let (storage, tracker) = setup().await;
        storage.mode.store(mode, Ordering::SeqCst);
        assert!(matches!(
            stamp(&tracker).await,
            Err(LiteError::JoinError { .. })
        ));
        assert_eq!(tracker.last_assigned(STREAM).await, 0);
        assert!(
            tracker
                .next_seq(STREAM)
                .await
                .unwrap_err()
                .to_string()
                .contains("Close and reopen")
        );
        assert!(stamp(&tracker).await.is_err());
        assert!(tracker.record_ack(STREAM, 1).await.is_err());
        assert_eq!(
            storage.get(PENDING, KEY).await.unwrap(),
            Some(payload(durable_seq))
        );
        let expected_frontier = (durable_seq != 0).then(|| {
            codec::encode(Frontier {
                last_assigned: durable_seq,
                last_acked: 0,
            })
        });
        assert_eq!(
            storage
                .get(Namespace::Meta, &codec::key(STREAM))
                .await
                .unwrap(),
            expected_frontier
        );
        let reopened = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        assert_eq!(reopened.last_assigned(STREAM).await, durable_seq);
        assert_eq!(stamp(&reopened).await.unwrap(), PendingStamp::Ready(1));
    }
}

#[tokio::test]
async fn interrupted_retirement_fences_stream_without_restamping_or_recreating_entry() {
    for (mode, committed) in [(6, false), (7, true)] {
        let (storage, tracker) = setup().await;
        stamp(&tracker).await.unwrap();
        storage.mode.store(mode, Ordering::SeqCst);
        assert!(matches!(
            retire(&tracker).await,
            Err(LiteError::JoinError { .. })
        ));
        assert_eq!(tracker.last_acked(STREAM).await, 0);
        assert!(tracker.next_seq(STREAM).await.is_err());
        assert!(stamp(&tracker).await.is_err());
        assert!(retire(&tracker).await.is_err());
        assert!(tracker.record_ack(STREAM, 1).await.is_err());
        assert_eq!(
            storage.get(PENDING, KEY).await.unwrap(),
            (!committed).then(|| payload(1))
        );
        let reopened = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        assert_eq!(reopened.last_assigned(STREAM).await, 1);
        assert_eq!(reopened.last_acked(STREAM).await, u64::from(committed));
        if committed {
            assert_eq!(stamp(&reopened).await.unwrap(), PendingStamp::Retired);
        } else {
            assert_eq!(stamp(&reopened).await.unwrap(), PendingStamp::Ready(1));
            assert_eq!(retire(&reopened).await.unwrap(), PendingRetirement::Removed);
        }
    }
}
