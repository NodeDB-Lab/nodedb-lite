// SPDX-License-Identifier: Apache-2.0
//! Owned source fencing wakes readers and vector waiters before releasing candidates.
//! Every publication of a committed source runs under the storage reader gate.

use super::{super::history_writes::HistoryWrite, OwnedSourceCommit, SourceCommitFinalizer};
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::engine::StorageEngine;
use crate::storage::pagedb_storage::PagedbStorageMem;
use crate::storage::prepared_outbound::PreparedOutboundBatch;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::sync::outbound::{
    DurableOutboundQueue, PendingColumnarBatch, PendingColumnarEntry,
    durable_queue::{
        PendingPayload,
        test_storage::{InterruptedStorage, Interruption},
    },
    vector::{PendingVectorInsert, PendingVectorOperation, VectorOutbound},
};
use crate::{LiteConfig, NodeDbLite};
use loro::LoroValue;
use nodedb_types::Namespace;
use std::{
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};

struct ObservedFinalizer(Arc<AtomicUsize>);
impl SourceCommitFinalizer for ObservedFinalizer {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        self.0.store(1, Ordering::Release);
        PublishNotes::new()
    }
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        self.0.store(2, Ordering::Release);
        error
    }
    fn abandon(self: Box<Self>) {
        self.0.store(3, Ordering::Release);
    }
}

fn insert() -> PendingVectorOperation {
    PendingVectorOperation::Insert {
        key: Vec::new(),
        entry: PendingVectorInsert {
            batch_id: 0,
            collection: "docs".into(),
            id: "a".into(),
            vector: vec![1.0, 2.0],
            dim: 2,
            field_name: "embedding".into(),
            seq: 0,
        },
    }
}

#[tokio::test]
async fn unknown_owned_source_wakes_read_and_vector_waiters_before_owner_close() {
    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let registry = Arc::clone(&db.fts_state.commits);
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let mut history = HistoryWrite::begin(&db.query_engine, guard.permit(), "docs")
        .await
        .unwrap();
    let fields = [("body", LoroValue::from("preparedbody"))];
    history
        .apply_with_sync(
            &mut db.crdt.lock_or_recover(),
            "docs",
            &[("a", CrdtUnitWrite::Upsert(&fields))],
            false,
        )
        .unwrap();
    let mut source = history
        .prepare(&db.query_engine, "docs")
        .await
        .unwrap()
        .unwrap();
    let queue = Arc::new(VectorOutbound::open(Arc::clone(&db.storage)).await.unwrap());
    source.native_queues.push(PreparedOutboundBatch::Vector(
        queue.prepare_entries(vec![insert()]).await.unwrap(),
    ));
    let retained = Arc::new(());
    let retained_weak = Arc::downgrade(&retained);
    source.retained_guards.push(Box::new(retained));
    let finalized = Arc::new(AtomicUsize::new(0));
    source.finalizer = Some(Box::new(ObservedFinalizer(Arc::clone(&finalized))));

    let mut queue_waiter = Box::pin(queue.pending_insert_count());
    std::future::poll_fn(|cx| match queue_waiter.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(_) => panic!("vector count bypassed retained source admission"),
    })
    .await;
    let mut read_waiter = Box::pin(registry.fenced());
    std::future::poll_fn(|cx| match read_waiter.as_mut().poll(cx) {
        Poll::Pending => Poll::Ready(()),
        Poll::Ready(_) => panic!("reader observed a fence before source storage"),
    })
    .await;
    db.storage().interrupt(Interruption::Unknown);
    assert!(guard.finish(source.execute().await).is_err());
    let read_error = tokio::time::timeout(Duration::from_secs(2), read_waiter)
        .await
        .unwrap();
    assert!(read_error.to_string().contains("receipt"));
    assert!(
        tokio::time::timeout(Duration::from_secs(2), queue_waiter)
            .await
            .unwrap()
            .is_err()
    );
    assert!(registry.read_witness().is_err());
    assert!(retained_weak.upgrade().is_some());
    assert_eq!(finalized.load(Ordering::Acquire), 0);

    queue.seal();
    tokio::time::timeout(Duration::from_secs(2), registry.drain())
        .await
        .unwrap();
    assert_eq!(finalized.load(Ordering::Acquire), 3);
    assert!(retained_weak.upgrade().is_none());
    queue.seal_and_drain().await;
}

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

/// The owned commit of one upsert of row `id` of `docs`.
async fn docs_source<S: StorageEngine>(
    db: &NodeDbLite<S>,
    permit: &TextMutationPermit,
    id: &str,
) -> OwnedSourceCommit<S> {
    let mut history = HistoryWrite::begin(&db.query_engine, permit, "docs")
        .await
        .unwrap();
    let fields = [("body", LoroValue::from("gatedbody"))];
    history
        .apply_with_sync(
            &mut db.crdt.lock_or_recover(),
            "docs",
            &[(id, CrdtUnitWrite::Upsert(&fields))],
            false,
        )
        .unwrap();
    history
        .prepare(&db.query_engine, "docs")
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn absent_owned_source_aborts_its_finalizer() {
    let db = NodeDbLite::open_with_config(InterruptedStorage::new().await, config())
        .await
        .unwrap();
    let registry = Arc::clone(&db.fts_state.commits);
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let mut source = docs_source(&db, guard.permit(), "a").await;
    let finalized = Arc::new(AtomicUsize::new(0));
    source.finalizer = Some(Box::new(ObservedFinalizer(Arc::clone(&finalized))));
    db.storage().interrupt(Interruption::Absent);
    assert!(guard.finish(source.execute().await).is_err());
    assert_eq!(finalized.load(Ordering::Acquire), 2);
    assert!(registry.check_available().is_ok());
    assert!(
        db.crdt
            .lock_or_recover()
            .read_document("docs", "a")
            .is_none()
    );
}

/// Stores each exposed commit id in a shared clock and log.
struct ClockFinalizer {
    clock: Arc<AtomicU64>,
    exposed: Arc<Mutex<Vec<u64>>>,
}
impl SourceCommitFinalizer for ClockFinalizer {
    fn expose(self: Box<Self>, commit: CommitId) -> PublishNotes {
        self.clock.store(commit.value(), Ordering::SeqCst);
        self.exposed.lock().unwrap().push(commit.value());
        PublishNotes::new()
    }
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self: Box<Self>) {}
}

/// The finalizer exposes last, so every capture that sees its commit sees the whole publication.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_captures_see_each_owned_source_publication_with_its_commit() {
    const ROUNDS: usize = 30;
    const READERS: usize = 2;
    let db =
        NodeDbLite::open_with_config(PagedbStorageMem::open_in_memory().await.unwrap(), config())
            .await
            .unwrap();
    let base = db.storage.db.latest_commit().value();
    let clock = Arc::new(AtomicU64::new(base));
    let exposed = Arc::new(Mutex::new(Vec::new()));
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..READERS)
        .map(|_| {
            let store = Arc::clone(&db.storage.db);
            let clock = Arc::clone(&clock);
            let done = Arc::clone(&done);
            tokio::spawn(async move {
                let mut captures = Vec::new();
                // Each reader captures once before it checks `done`, so
                // every reader returns at least one capture.
                loop {
                    let stop = done.load(Ordering::SeqCst);
                    let seen = Arc::clone(&clock);
                    let (read, (pinned, counter)) = store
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
    for round in 0..ROUNDS {
        let guard = db.fts_state.admit_mutation().await.unwrap();
        let mut source = docs_source(&db, guard.permit(), &format!("row{round}")).await;
        source.finalizer = Some(Box::new(ClockFinalizer {
            clock: Arc::clone(&clock),
            exposed: Arc::clone(&exposed),
        }));
        guard.finish(source.execute().await).unwrap();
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

/// Records the queue's high water when the finalizer is exposed.
struct QueueProbe {
    queue: DurableOutboundQueue<PagedbStorageMem>,
    seen: Arc<AtomicU64>,
}
impl SourceCommitFinalizer for QueueProbe {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        self.seen.store(self.queue.high_water(), Ordering::SeqCst);
        PublishNotes::new()
    }
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self: Box<Self>) {}
}

#[tokio::test]
async fn native_queues_publish_after_the_exposed_finalizer() {
    let db =
        NodeDbLite::open_with_config(PagedbStorageMem::open_in_memory().await.unwrap(), config())
            .await
            .unwrap();
    let queue = DurableOutboundQueue::open(Arc::clone(&db.storage), Namespace::ColumnarPending)
        .await
        .unwrap();
    let prior = queue.high_water();
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let mut source = docs_source(&db, guard.permit(), "a").await;
    source.native_queues.push(PreparedOutboundBatch::Native(
        queue.prepare(1, columnar_payloads).await.unwrap(),
    ));
    let seen = Arc::new(AtomicU64::new(u64::MAX));
    source.finalizer = Some(Box::new(QueueProbe {
        queue: queue.clone(),
        seen: Arc::clone(&seen),
    }));
    guard.finish(source.execute().await).unwrap();
    assert_eq!(
        seen.load(Ordering::SeqCst),
        prior,
        "the queue published under the gate"
    );
    assert_eq!(queue.high_water(), prior + 1);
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
