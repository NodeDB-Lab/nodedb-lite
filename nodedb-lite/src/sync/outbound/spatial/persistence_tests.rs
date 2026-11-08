//! Strict Spatial queue integration and owned stamp outcomes.

use crate::sync::{
    outbound::{
        SpatialOutbound,
        durable_queue::test_storage::{InterruptedStorage, Interruption},
    },
    stream_seq::StreamSeqTracker,
};
use nodedb_types::{
    geometry::{Geometry, SridGeometry},
    sync::wire::{EngineKind, stream_id_for},
};
use std::{sync::Arc, time::Duration};

fn geometry() -> SridGeometry {
    SridGeometry::wgs84(Geometry::point(1.0, 2.0))
}
#[tokio::test]
async fn empty_reopen_preserves_spatial_durable_identity() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.stage_insert("a", "point", "first", &geometry());
    queue.flush_staging().await.unwrap();
    let (key, first) = queue.drain_inserts(1).await.unwrap().remove(0);
    assert_eq!(key, first.batch_id.to_be_bytes());
    queue.ack_insert_keys(&[key]).await.unwrap();
    drop(queue);
    let queue = SpatialOutbound::open(storage).await.unwrap();
    queue.stage_insert("a", "point", "next", &geometry());
    let (key, next) = queue.drain_inserts(1).await.unwrap().remove(0);
    assert_eq!(key, next.batch_id.to_be_bytes());
    assert!(next.batch_id > first.batch_id);
}
#[tokio::test]
async fn spatial_stamp_resolves_exact_absent_and_committed_error_outcomes() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.stage_insert("a", "point", "first", &geometry());
    queue.flush_staging().await.unwrap();
    let (key, mut entry) = queue.drain_inserts(1).await.unwrap().remove(0);
    let tracker = StreamSeqTracker::load(Arc::clone(&storage)).await.unwrap();
    entry.seq = tracker
        .next_seq(stream_id_for(EngineKind::Spatial, "a"))
        .await
        .unwrap();
    storage.interrupt(Interruption::Absent);
    assert!(queue.update_insert_entry(&key, &entry).await.is_err());
    assert_eq!(queue.drain_inserts(1).await.unwrap()[0].1.seq, 0);
    storage.interrupt(Interruption::Committed);
    queue.update_insert_entry(&key, &entry).await.unwrap();
    drop(queue);
    let queue = SpatialOutbound::open(storage).await.unwrap();
    assert_eq!(queue.drain_inserts(1).await.unwrap()[0].1.seq, entry.seq);
}
#[tokio::test]
async fn spatial_stamp_rejects_immutable_payload_changes() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.stage_delete("a", "point", "first");
    queue.flush_staging().await.unwrap();
    let (key, mut entry) = queue.drain_deletes(1).await.unwrap().remove(0);
    entry.doc_id = "different".into();
    entry.seq = 1;
    assert!(queue.update_delete_entry(&key, &entry).await.is_err());
    assert!(queue.pending_delete_count().await.is_err());
}
#[tokio::test]
async fn spatial_unknown_stamp_retains_owned_lease_until_close() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let queue = SpatialOutbound::open(Arc::clone(&storage)).await.unwrap();
    queue.stage_delete("a", "point", "first");
    queue.flush_staging().await.unwrap();
    let (key, mut entry) = queue.drain_deletes(1).await.unwrap().remove(0);
    entry.seq = 1;
    storage.interrupt(Interruption::Unknown);
    assert!(queue.update_delete_entry(&key, &entry).await.is_err());
    assert!(queue.pending_delete_count().await.is_err());
    queue.seal();
    tokio::time::timeout(Duration::from_secs(2), queue.seal_and_drain())
        .await
        .unwrap();
}
