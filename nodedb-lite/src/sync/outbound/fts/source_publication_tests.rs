// SPDX-License-Identifier: Apache-2.0
//! Read witnesses span finalizers and actual outbound publication.

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::{
    history_writes::HistoryWrite, source_commit::SourceCommitFinalizer,
};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};
use loro::LoroValue;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    time::Duration,
};

struct ReleaseOnDrop(mpsc::Sender<()>);
impl Drop for ReleaseOnDrop {
    fn drop(&mut self) {
        let _ = self.0.send(());
    }
}

struct PausedFinalizer {
    entered: mpsc::Sender<()>,
    release: mpsc::Receiver<()>,
    finished: Arc<AtomicBool>,
}
impl SourceCommitFinalizer for PausedFinalizer {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let _ = self.entered.send(());
        let _ = self.release.recv();
        self.finished.store(true, Ordering::Release);
        PublishNotes::new()
    }
    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
    fn abandon(self: Box<Self>) {}
}

#[tokio::test]
async fn owned_source_epoch_spans_finalizer_and_actual_text_queue_publication() {
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let guard = db.fts_state.admit_mutation().await.unwrap();
    let mut history = HistoryWrite::begin(&db.query_engine, guard.permit(), "docs")
        .await
        .unwrap();
    let fields = [("body", LoroValue::from("publishedbody"))];
    history
        .apply(
            &mut db.crdt.lock_or_recover(),
            "docs",
            &[("a", CrdtUnitWrite::Upsert(&fields))],
        )
        .unwrap();
    let mut source = history
        .prepare(&db.query_engine, "docs")
        .await
        .unwrap()
        .unwrap();
    // A live candidate keeps the admission. The prepared source holds its own.
    drop(history);
    let queue = Arc::clone(db.fts_outbound.as_ref().unwrap());
    let registry = Arc::clone(&db.fts_state.commits);
    let before = registry.read_witness().unwrap();
    let finished = Arc::new(AtomicBool::new(false));
    let (finalizer_enter, finalizer_entered) = mpsc::channel();
    let (finalizer_release, finalizer_resume) = mpsc::channel();
    let (queue_enter, queue_entered) = mpsc::channel();
    let (queue_release, queue_resume) = mpsc::channel();
    source.finalizer = Some(Box::new(PausedFinalizer {
        entered: finalizer_enter,
        release: finalizer_resume,
        finished: Arc::clone(&finished),
    }));
    queue.set_publication_hook(move || {
        let _ = queue_enter.send(());
        let _ = queue_resume.recv();
    });
    let observed_registry = Arc::clone(&registry);
    let primary = Arc::clone(&db.crdt);
    let shared = Arc::clone(&queue.shared);
    let observed_finished = Arc::clone(&finished);
    let observer = std::thread::spawn(move || {
        let release_finalizer = ReleaseOnDrop(finalizer_release);
        let release_queue = ReleaseOnDrop(queue_release);
        finalizer_entered
            .recv_timeout(Duration::from_secs(2))
            .unwrap();
        assert!(
            primary
                .lock_or_recover()
                .read_document("docs", "a")
                .is_some()
        );
        assert!(!observed_finished.load(Ordering::Acquire));
        assert_eq!(shared.state.lock_or_recover().durable, [0, 0]);
        assert!(matches!(
            observed_registry.read_witness(),
            Err(LiteError::RetryableRefusal { .. })
        ));
        assert!(observed_registry.check_witness(before).is_err());
        drop(release_finalizer);

        queue_entered.recv_timeout(Duration::from_secs(2)).unwrap();
        assert!(observed_finished.load(Ordering::Acquire));
        assert!(
            primary
                .lock_or_recover()
                .read_document("docs", "a")
                .is_some()
        );
        assert_eq!(shared.state.lock_or_recover().durable, [0, 0]);
        assert!(matches!(
            observed_registry.read_witness(),
            Err(LiteError::RetryableRefusal { .. })
        ));
        assert!(observed_registry.check_witness(before).is_err());
        drop(release_queue);
    });
    let result = guard.finish(source.execute().await);
    observer.join().unwrap();
    result.unwrap();
    assert!(finished.load(Ordering::Acquire));
    assert_eq!(queue.pending_index_count().await.unwrap(), 1);
    assert!(registry.read_witness().is_ok());
    assert!(registry.check_witness(before).is_err());
    db.shutdown().await;
}
