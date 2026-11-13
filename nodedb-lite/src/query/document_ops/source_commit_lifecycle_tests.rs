// SPDX-License-Identifier: Apache-2.0
//! Owned source fencing wakes readers and vector waiters before releasing candidates.

use super::{super::history_writes::HistoryWrite, SourceCommitFinalizer};
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::storage::prepared_outbound::PreparedOutboundBatch;
use crate::sync::outbound::{
    durable_queue::test_storage::{InterruptedStorage, Interruption},
    vector::{PendingVectorInsert, PendingVectorOperation, VectorOutbound},
};
use crate::{LiteConfig, NodeDbLite};
use loro::LoroValue;
use std::{
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::Poll,
    time::Duration,
};

struct ObservedFinalizer(Arc<AtomicUsize>);
impl SourceCommitFinalizer for ObservedFinalizer {
    fn commit(self: Box<Self>) {
        self.0.store(1, Ordering::Release);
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
