//! Shared receipt exclusion and owned source outcome coverage.

use super::{SourceOutcome, SourceReceipt};
use crate::{
    engine::fts::critical::CriticalCommits,
    error::LiteError,
    storage::{
        engine::{StorageEngine, WriteOp},
        source_commit::{OwnedPreparedSource, PreparedSourcePublication},
    },
    sync::outbound::{
        ColumnarOutbound,
        durable_queue::test_storage::{InterruptedStorage, Interruption},
    },
};
use nodedb_types::Namespace;
use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

struct Publication(Arc<AtomicUsize>);
impl PreparedSourcePublication for Publication {
    fn publish(self) {
        self.0.store(1, Ordering::Release);
    }
    fn abort(self, error: LiteError) -> LiteError {
        self.0.store(2, Ordering::Release);
        error
    }
    fn abandon(self) {
        self.0.store(3, Ordering::Release);
    }
}
async fn source(
    storage: Arc<InterruptedStorage>,
    registry: Arc<CriticalCommits>,
    published: Arc<AtomicUsize>,
) -> OwnedPreparedSource<InterruptedStorage, Publication> {
    let queue = ColumnarOutbound::open(Arc::clone(&storage)).await.unwrap();
    let batch = queue.prepare_rows("a", vec![vec![]], vec![]).await.unwrap();
    OwnedPreparedSource {
        storage,
        registry,
        publication: Publication(published),
        writes: vec![WriteOp::Put {
            ns: Namespace::Meta,
            key: b"source-test".to_vec(),
            value: b"candidate".to_vec(),
        }],
        queues: vec![batch],
        guards: vec![],
    }
}
#[tokio::test]
async fn receipt_lease_serializes_prior_reads_and_writes() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    let mut next = Box::pin(SourceReceipt::prepare(&storage, &registry));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut next)
            .await
            .is_err()
    );
    assert!(matches!(
        receipt.persist(&storage, &[receipt.write()]).await,
        SourceOutcome::Committed
    ));
    receipt.resolved();
    drop(receipt);
    let next = next.await.unwrap();
    assert!(matches!(
        next.persist(&storage, &[next.write()]).await,
        SourceOutcome::Committed
    ));
    next.resolved();
    assert!(registry.check_available().is_ok());
}
#[tokio::test]
async fn source_candidates_publish_after_error_with_expected_receipt() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let registry = Arc::new(CriticalCommits::default());
    let publication = Arc::new(AtomicUsize::new(0));
    let commit = source(
        Arc::clone(&storage),
        Arc::clone(&registry),
        Arc::clone(&publication),
    )
    .await;
    storage.interrupt(Interruption::Committed);
    commit.execute().await.unwrap();
    assert_eq!(publication.load(Ordering::Acquire), 1);
    let queue = ColumnarOutbound::open(storage).await.unwrap();
    assert_eq!(queue.len().await.unwrap(), 1);
    assert!(registry.check_available().is_ok());
}
#[tokio::test]
async fn exact_prior_receipt_aborts_source_and_queue_candidates() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let registry = Arc::new(CriticalCommits::default());
    let publication = Arc::new(AtomicUsize::new(0));
    let commit = source(
        Arc::clone(&storage),
        Arc::clone(&registry),
        Arc::clone(&publication),
    )
    .await;
    storage.interrupt(Interruption::Absent);
    assert!(commit.execute().await.is_err());
    assert_eq!(publication.load(Ordering::Acquire), 2);
    assert_eq!(storage.count(Namespace::ColumnarPending).await.unwrap(), 0);
    assert!(registry.check_available().is_ok());
}
#[tokio::test]
async fn unknown_receipt_retains_candidates_until_registry_closes() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let registry = Arc::new(CriticalCommits::default());
    let publication = Arc::new(AtomicUsize::new(0));
    let commit = source(
        Arc::clone(&storage),
        Arc::clone(&registry),
        Arc::clone(&publication),
    )
    .await;
    storage.interrupt(Interruption::Unknown);
    assert!(commit.execute().await.is_err());
    assert_eq!(publication.load(Ordering::Acquire), 0);
    assert!(registry.check_available().is_err());
    tokio::time::timeout(Duration::from_secs(2), registry.drain())
        .await
        .unwrap();
    assert_eq!(publication.load(Ordering::Acquire), 3);
}
#[tokio::test]
async fn cancelled_source_caller_cannot_release_owned_receipt_or_candidate() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let registry = Arc::new(CriticalCommits::default());
    let publication = Arc::new(AtomicUsize::new(0));
    let commit = source(
        Arc::clone(&storage),
        Arc::clone(&registry),
        Arc::clone(&publication),
    )
    .await;
    storage.interrupt(Interruption::Pause);
    let task = tokio::spawn(commit.execute());
    storage.entered.notified().await;
    task.abort();
    assert_eq!(publication.load(Ordering::Acquire), 0);
    storage.resume.notify_one();
    tokio::time::timeout(Duration::from_secs(2), registry.drain())
        .await
        .unwrap();
    assert_eq!(publication.load(Ordering::Acquire), 1);
    assert!(
        storage
            .get(Namespace::Meta, b"source-test")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn different_receipt_never_proves_batch_absence() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    storage
        .put(
            Namespace::Meta,
            b"source_commit_receipt",
            b"different-receipt",
        )
        .await
        .unwrap();
    storage.interrupt(Interruption::Absent);
    assert!(matches!(
        receipt.persist(&storage, &[receipt.write()]).await,
        SourceOutcome::Unknown(_)
    ));
    drop(receipt);
    assert!(registry.check_available().is_err());
}

#[tokio::test]
async fn registry_fence_releases_receipt_waiters_before_unknown_owner_closes() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    let mut waiting = Box::pin(SourceReceipt::prepare(&storage, &registry));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut waiting)
            .await
            .is_err()
    );
    registry.fence("injected unresolved source outcome".into());
    assert!(
        tokio::time::timeout(Duration::from_secs(2), waiting)
            .await
            .unwrap()
            .is_err()
    );
    drop(receipt);
}
