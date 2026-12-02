// SPDX-License-Identifier: Apache-2.0
use super::*;
use crate::storage::pagedb_storage::{PagedbStorageDefault, PagedbStorageMem};
use std::sync::Arc;

async fn make_tracker() -> StreamSeqTracker<PagedbStorageMem> {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    StreamSeqTracker::load(storage).await.unwrap()
}

#[tokio::test]
async fn next_seq_starts_at_one() {
    let tracker = make_tracker().await;
    let seq = tracker.next_seq(1).await.unwrap();
    assert_eq!(seq, 1);
}

#[tokio::test]
async fn next_seq_is_monotonic() {
    let tracker = make_tracker().await;
    let s1 = tracker.next_seq(42).await.unwrap();
    let s2 = tracker.next_seq(42).await.unwrap();
    let s3 = tracker.next_seq(42).await.unwrap();
    assert_eq!(s1, 1);
    assert_eq!(s2, 2);
    assert_eq!(s3, 3);
}

#[tokio::test]
async fn next_seq_survives_reload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream_seq_test.pagedb");

    {
        let storage = Arc::new(
            PagedbStorageDefault::open(&path, crate::storage::encryption::Encryption::Plaintext)
                .await
                .unwrap(),
        );
        let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        assert_eq!(tracker.next_seq(7).await.unwrap(), 1);
        assert_eq!(tracker.next_seq(7).await.unwrap(), 2);
    }

    {
        let storage = Arc::new(
            PagedbStorageDefault::open(&path, crate::storage::encryption::Encryption::Plaintext)
                .await
                .unwrap(),
        );
        let tracker = StreamSeqTracker::load(storage).await.unwrap();
        // Must resume from 2, not restart from 0.
        assert_eq!(
            tracker.next_seq(7).await.unwrap(),
            3,
            "seq must resume from durable last_assigned on reload"
        );
    }
}

#[tokio::test]
async fn record_ack_advances_and_survives_reload() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("stream_seq_ack_test.pagedb");

    {
        let storage = Arc::new(
            PagedbStorageDefault::open(&path, crate::storage::encryption::Encryption::Plaintext)
                .await
                .unwrap(),
        );
        let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
        tracker.next_seq(5).await.unwrap(); // assigns 1
        tracker.next_seq(5).await.unwrap(); // assigns 2
        tracker.record_ack(5, 2).await.unwrap();
        assert_eq!(tracker.last_acked(5).await, 2);
    }

    {
        let storage = Arc::new(
            PagedbStorageDefault::open(&path, crate::storage::encryption::Encryption::Plaintext)
                .await
                .unwrap(),
        );
        let tracker = StreamSeqTracker::load(storage).await.unwrap();
        assert_eq!(
            tracker.last_acked(5).await,
            2,
            "last_acked must survive storage restart"
        );
    }
}

#[tokio::test]
async fn record_ack_is_noop_if_not_advancing() {
    let tracker = make_tracker().await;
    tracker.next_seq(3).await.unwrap();
    tracker.record_ack(3, 1).await.unwrap();
    assert_eq!(tracker.last_acked(3).await, 1);
    // Recording same or lower is a no-op.
    tracker.record_ack(3, 1).await.unwrap();
    tracker.record_ack(3, 0).await.unwrap();
    assert_eq!(tracker.last_acked(3).await, 1);
}

#[tokio::test]
async fn two_stream_ids_are_independent() {
    let tracker = make_tracker().await;
    assert_eq!(tracker.next_seq(10).await.unwrap(), 1);
    assert_eq!(tracker.next_seq(10).await.unwrap(), 2);
    // Stream 20 starts independently at 1.
    assert_eq!(tracker.next_seq(20).await.unwrap(), 1);
    assert_eq!(tracker.next_seq(20).await.unwrap(), 2);
    // Stream 10 continues from where it left off.
    assert_eq!(tracker.next_seq(10).await.unwrap(), 3);

    tracker.record_ack(10, 2).await.unwrap();
    assert_eq!(tracker.last_acked(10).await, 2);
    // Stream 20's ack is unaffected.
    assert_eq!(tracker.last_acked(20).await, 0);
}
