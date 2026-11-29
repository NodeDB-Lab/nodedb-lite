//! Shared receipt exclusion and owned source outcome coverage.

use super::{SourceOutcome, SourceReceipt};
use crate::{
    engine::fts::critical::CriticalCommits,
    error::LiteError,
    storage::{
        engine::{StorageEngine, WriteOp},
        pagedb_storage::PagedbStorageMem,
        publish_hook::{CommitId, PublishHook, RecordedHook, UNNUMBERED_COMMIT},
        publish_notes::PublishNotes,
        source_commit::{OwnedPreparedSource, PreparedSourcePublication},
    },
    sync::outbound::{
        ColumnarOutbound, DurableOutboundQueue, PendingColumnarBatch, PendingColumnarEntry,
        durable_queue::{
            PendingPayload,
            test_storage::{InterruptedStorage, Interruption},
        },
    },
};
use nodedb_types::Namespace;
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

struct Publication(Arc<AtomicUsize>);
impl PreparedSourcePublication for Publication {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.0.store(1, Ordering::Release);
        PublishNotes::new()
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
    let plan = crate::sync::outbound::ColumnarOutboundPlan {
        inserts: vec![vec![]],
        ..Default::default()
    };
    let batch = queue.prepare_ops("a", plan).await.unwrap();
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
        receipt
            .persist_published(&storage, &[receipt.write()], &mut RecordedHook::default())
            .await,
        SourceOutcome::Committed
    ));
    receipt.resolved();
    drop(receipt);
    let next = next.await.unwrap();
    assert!(matches!(
        next.persist_published(&storage, &[next.write()], &mut RecordedHook::default())
            .await,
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
    assert!(registry.read_witness().is_ok());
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
    assert!(matches!(
        registry.read_witness(),
        Err(LiteError::RetryableRefusal { .. })
    ));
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
        receipt
            .persist_published(&storage, &[receipt.write()], &mut RecordedHook::default())
            .await,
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

struct PausedPublication {
    source: Arc<AtomicUsize>,
    derived: Arc<AtomicUsize>,
    entered: Arc<tokio::sync::Notify>,
    release: Arc<std::sync::Barrier>,
}
impl PreparedSourcePublication for PausedPublication {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.source.store(1, Ordering::Release);
        self.entered.notify_one();
        self.release.wait();
        self.derived.store(1, Ordering::Release);
        PublishNotes::new()
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compound_reads_reject_the_source_to_derived_publication_interval() {
    let storage = Arc::new(InterruptedStorage::new().await);
    let registry = Arc::new(CriticalCommits::default());
    let before = registry.read_witness().unwrap();
    let source = Arc::new(AtomicUsize::new(0));
    let derived = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(std::sync::Barrier::new(2));
    let commit = OwnedPreparedSource {
        storage,
        registry: Arc::clone(&registry),
        writes: Vec::new(),
        publication: PausedPublication {
            source: Arc::clone(&source),
            derived: Arc::clone(&derived),
            entered: Arc::clone(&entered),
            release: Arc::clone(&release),
        },
        queues: Vec::new(),
        guards: Vec::new(),
    };
    let task = tokio::spawn(commit.execute());
    entered.notified().await;
    assert_eq!(source.load(Ordering::Acquire), 1);
    assert_eq!(derived.load(Ordering::Acquire), 0);
    let during = registry.read_witness();
    let changed = registry.check_witness(before);
    release.wait();
    task.await.unwrap().unwrap();
    assert!(matches!(during, Err(LiteError::RetryableRefusal { .. })));
    assert!(matches!(changed, Err(LiteError::RetryableRefusal { .. })));
    assert_eq!(derived.load(Ordering::Acquire), 1);
    assert!(registry.read_witness().is_ok());
    assert!(registry.check_witness(before).is_err());
}

#[tokio::test]
async fn successive_receipt_reservations_keep_each_active_publication_odd() {
    use std::{future::Future, task::Poll};

    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let before_first = registry.read_witness().unwrap();
    let first = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    let mut second = Box::pin(SourceReceipt::prepare(&storage, &registry));
    std::future::poll_fn(|cx| match second.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(_) => panic!("second receipt bypassed the first receipt lease"),
    })
    .await;
    assert!(registry.check_witness(before_first).is_err());
    first.resolved();
    let between = registry.read_witness().unwrap();
    drop(first);

    let second = second.await.unwrap();
    assert!(matches!(
        registry.read_witness(),
        Err(LiteError::RetryableRefusal { .. })
    ));
    assert!(registry.check_witness(between).is_err());
    let mut third = Box::pin(SourceReceipt::prepare(&storage, &registry));
    std::future::poll_fn(|cx| match third.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(_) => panic!("third receipt bypassed the second receipt lease"),
    })
    .await;
    assert!(matches!(
        registry.read_witness(),
        Err(LiteError::RetryableRefusal { .. })
    ));
    second.resolved();
    let after_second = registry.read_witness().unwrap();
    assert!(registry.check_witness(between).is_err());
    drop(second);

    let third = third.await.unwrap();
    assert!(registry.check_witness(after_second).is_err());
    assert!(matches!(
        registry.read_witness(),
        Err(LiteError::RetryableRefusal { .. })
    ));
    third.resolved();
    drop(third);
    assert!(registry.read_witness().is_ok());
}

/// Records the commit it receives and the latest storage commit at that point.
struct LatestAtPublish {
    db: Arc<pagedb::Db<pagedb::vfs::memory::MemVfs>>,
    seen: Option<(CommitId, CommitId)>,
}
impl LatestAtPublish {
    fn new(storage: &InterruptedStorage) -> Self {
        Self {
            db: Arc::clone(&storage.inner.db),
            seen: None,
        }
    }
}
impl PublishHook for LatestAtPublish {
    fn at_publish(&mut self, commit: CommitId) {
        self.seen = Some((commit, self.db.latest_commit()));
    }
    fn ran(&self) -> bool {
        self.seen.is_some()
    }
}
fn candidate() -> WriteOp {
    WriteOp::Put {
        ns: Namespace::Meta,
        key: b"source-test".to_vec(),
        value: b"candidate".to_vec(),
    }
}

#[tokio::test]
async fn default_published_write_runs_the_hook_after_the_write() {
    let storage = InterruptedStorage::new().await;
    let before = storage.inner.db.latest_commit();
    let mut hook = LatestAtPublish::new(&storage);
    let commit = storage
        .batch_write_published(&[candidate()], &mut hook)
        .await
        .unwrap();
    assert_eq!(commit, None);
    let (published, latest) = hook.seen.unwrap();
    assert_eq!(published, UNNUMBERED_COMMIT);
    assert!(latest > before, "the hook ran before the write committed");

    storage.interrupt(Interruption::Absent);
    let mut refused = LatestAtPublish::new(&storage);
    assert!(
        storage
            .batch_write_published(&[candidate()], &mut refused)
            .await
            .is_err()
    );
    assert!(!refused.ran());
}

#[tokio::test]
async fn published_receipt_runs_the_hook_once_on_success() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    let mut hook = RecordedHook::default();
    assert!(matches!(
        receipt
            .persist_published(&storage, &[receipt.write(), candidate()], &mut hook)
            .await,
        SourceOutcome::Committed
    ));
    assert_eq!(hook.durable, vec![UNNUMBERED_COMMIT]);
    assert_eq!(hook.published, vec![UNNUMBERED_COMMIT]);
    receipt.resolved();
    assert!(registry.check_available().is_ok());
}

#[tokio::test]
async fn committed_receipt_after_an_error_runs_the_hook_once() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    storage.interrupt(Interruption::Committed);
    let mut hook = RecordedHook::default();
    assert!(matches!(
        receipt
            .persist_published(&storage, &[receipt.write(), candidate()], &mut hook)
            .await,
        SourceOutcome::Committed
    ));
    assert_eq!(hook.durable, vec![UNNUMBERED_COMMIT]);
    assert_eq!(hook.published, vec![UNNUMBERED_COMMIT]);
    receipt.resolved();
    assert!(
        storage
            .get(Namespace::Meta, b"source-test")
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn absent_receipt_runs_no_hook() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    storage.interrupt(Interruption::Absent);
    let mut hook = RecordedHook::default();
    assert!(matches!(
        receipt
            .persist_published(&storage, &[receipt.write(), candidate()], &mut hook)
            .await,
        SourceOutcome::Absent(_)
    ));
    assert!(hook.durable.is_empty());
    assert!(hook.published.is_empty());
    receipt.resolved();
    assert!(registry.check_available().is_ok());
}

#[tokio::test]
async fn unknown_receipt_runs_no_hook() {
    let storage = InterruptedStorage::new().await;
    let registry = Arc::new(CriticalCommits::default());
    let receipt = SourceReceipt::prepare(&storage, &registry).await.unwrap();
    storage.interrupt(Interruption::Unknown);
    let mut hook = RecordedHook::default();
    assert!(matches!(
        receipt
            .persist_published(&storage, &[receipt.write(), candidate()], &mut hook)
            .await,
        SourceOutcome::Unknown(_)
    ));
    assert!(hook.durable.is_empty());
    assert!(hook.published.is_empty());
    drop(receipt);
    assert!(registry.check_available().is_err());
}

/// Stores each exposed commit id in a shared clock and log.
struct ClockPublication {
    clock: Arc<AtomicU64>,
    exposed: Arc<Mutex<Vec<u64>>>,
}
impl PreparedSourcePublication for ClockPublication {
    fn expose(self, commit: CommitId) -> PublishNotes {
        self.clock.store(commit.value(), Ordering::SeqCst);
        self.exposed.lock().unwrap().push(commit.value());
        PublishNotes::new()
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}

/// Every capture pins a commit and sees the clock the latest source commit at or below it exposed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_captures_see_each_source_publication_with_its_commit() {
    const ROUNDS: usize = 60;
    const READERS: usize = 2;
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let registry = Arc::new(CriticalCommits::default());
    let base = storage.db.latest_commit().value();
    let clock = Arc::new(AtomicU64::new(base));
    let exposed = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let db = Arc::clone(&storage.db);
            let clock = Arc::clone(&clock);
            let done = Arc::clone(&done);
            tokio::spawn(async move {
                let mut captures = Vec::new();
                // Each reader captures once before it checks `done`, so
                // every reader returns at least one capture.
                loop {
                    let stop = done.load(Ordering::SeqCst);
                    let seen = Arc::clone(&clock);
                    let (read, (pinned, counter)) = db
                        .begin_read_owned_with(false, move |commit| {
                            (commit, seen.load(Ordering::SeqCst))
                        })
                        .await
                        .unwrap();
                    drop(read);
                    captures.push((pinned.value(), counter));
                    if stop {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                captures
            })
        })
        .collect();
    for _ in 0..ROUNDS {
        OwnedPreparedSource {
            storage: Arc::clone(&storage),
            registry: Arc::clone(&registry),
            writes: vec![candidate()],
            publication: ClockPublication {
                clock: Arc::clone(&clock),
                exposed: Arc::clone(&exposed),
            },
            queues: Vec::new(),
            guards: Vec::new(),
        }
        .execute()
        .await
        .unwrap();
    }
    done.store(true, Ordering::SeqCst);
    let exposed = exposed.lock().unwrap().clone();
    assert_eq!(exposed.len(), ROUNDS);
    assert!(exposed.iter().all(|commit| *commit > base));
    for reader in readers {
        let captures = reader.await.unwrap();
        assert!(!captures.is_empty());
        for (pinned, counter) in captures {
            let expected = exposed
                .iter()
                .copied()
                .filter(|commit| *commit <= pinned)
                .max()
                .unwrap_or(base);
            assert_eq!(
                counter, expected,
                "a capture at commit {pinned} saw the publication of another commit"
            );
        }
    }
}

/// Records the queue's high water when the publication is exposed.
struct QueueProbe {
    queue: DurableOutboundQueue<PagedbStorageMem>,
    seen: Arc<AtomicU64>,
}
impl PreparedSourcePublication for QueueProbe {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.seen.store(self.queue.high_water(), Ordering::SeqCst);
        PublishNotes::new()
    }
    fn abort(self, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self) {}
}

#[tokio::test]
async fn outbound_queues_publish_after_the_exposed_publication() {
    let storage = Arc::new(PagedbStorageMem::open_in_memory().await.unwrap());
    let registry = Arc::new(CriticalCommits::default());
    let queue = DurableOutboundQueue::open(Arc::clone(&storage), Namespace::ColumnarPending)
        .await
        .unwrap();
    let batch = queue.prepare(1, columnar_payloads).await.unwrap();
    let seen = Arc::new(AtomicU64::new(u64::MAX));
    OwnedPreparedSource {
        storage,
        registry: Arc::clone(&registry),
        writes: vec![candidate()],
        publication: QueueProbe {
            queue: queue.clone(),
            seen: Arc::clone(&seen),
        },
        queues: vec![batch],
        guards: Vec::new(),
    }
    .execute()
    .await
    .unwrap();
    assert_eq!(
        seen.load(Ordering::SeqCst),
        0,
        "the queue published under the gate"
    );
    assert_eq!(queue.high_water(), 1);
    assert!(registry.check_available().is_ok());
}

/// One columnar row batch per reserved ID, in the queue's own payload codec.
fn columnar_payloads(ids: &[u64]) -> Result<Vec<Vec<u8>>, LiteError> {
    ids.iter()
        .map(|id| {
            PendingColumnarEntry::Insert(PendingColumnarBatch {
                batch_id: *id,
                collection: "a".into(),
                rows: vec![vec![]],
                schema_bytes: Vec::new(),
                seq: 0,
            })
            .encode()
        })
        .collect()
}
