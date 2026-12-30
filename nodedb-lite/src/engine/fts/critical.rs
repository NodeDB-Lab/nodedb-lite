// SPDX-License-Identifier: Apache-2.0

//! Drain durable source tasks without cancellation or aborts.

use std::sync::{Arc, Mutex, Weak};
use tokio::sync::watch;

use crate::error::LiteError;
use crate::nodedb::LockExt;

#[derive(Default)]
struct State {
    active: usize,
    closed: bool,
    fence: Option<String>,
    owner: Weak<SourceCommitOwner>,
    publication_epoch: u64,
    /// Set once a read-only open completes. Every write admission refuses.
    read_only: bool,
    /// Spawned commit task handles joined during `drain()` so captured
    /// `Arc<S>` handles drop before `shutdown()` returns.
    #[cfg(not(target_arch = "wasm32"))]
    tasks: Vec<crate::runtime::TaskHandle>,
}

pub(crate) struct CriticalCommits {
    state: Mutex<State>,
    changed: watch::Sender<usize>,
    pub(crate) receipt_io: Arc<tokio::sync::Mutex<()>>,
    /// The store's published clock and open snapshot pins.
    pub(crate) snapshots: Arc<crate::storage::snapshot::SnapshotCore>,
}

impl Default for CriticalCommits {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            changed: watch::channel(0).0,
            receipt_io: Arc::new(tokio::sync::Mutex::new(())),
            snapshots: Arc::new(crate::storage::snapshot::SnapshotCore::new()),
        }
    }
}

/// Shared by public query views. Owned commit tasks retain component handles only.
pub(crate) struct SourceCommitOwner {
    commits: Arc<CriticalCommits>,
}

impl Drop for SourceCommitOwner {
    fn drop(&mut self) {
        self.commits.signal_close();
    }
}

pub(crate) struct CommitRegistration(Arc<CriticalCommits>);

impl CriticalCommits {
    /// Keep the source lifecycle open until the last public query view drops.
    pub(crate) fn owner(self: &Arc<Self>) -> Arc<SourceCommitOwner> {
        let mut state = self.state.lock_or_recover();
        if let Some(owner) = state.owner.upgrade() {
            return owner;
        }
        let owner = Arc::new(SourceCommitOwner {
            commits: Arc::clone(self),
        });
        state.owner = Arc::downgrade(&owner);
        owner
    }

    pub(crate) fn check_readable(&self) -> Result<(), LiteError> {
        let state = self.state.lock_or_recover();
        match &state.fence {
            Some(detail) => Err(LiteError::Storage {
                detail: detail.clone(),
            }),
            None => Ok(()),
        }
    }

    /// Capture a compound read before inspecting independently published components.
    pub(crate) fn read_witness(&self) -> Result<u64, LiteError> {
        let state = self.state.lock_or_recover();
        if let Some(detail) = &state.fence {
            return Err(LiteError::Storage {
                detail: detail.clone(),
            });
        }
        if state.publication_epoch % 2 != 0 {
            return Err(publication_retry());
        }
        Ok(state.publication_epoch)
    }

    pub(crate) fn check_witness(&self, witness: u64) -> Result<(), LiteError> {
        let current = self.read_witness()?;
        if current != witness {
            return Err(publication_retry());
        }
        Ok(())
    }

    /// Capture an optimistic read witness outside a snapshot scope.
    ///
    /// Inside a snapshot scope, checks readability and returns `None` because
    /// the pinned snapshot already isolates the read from concurrent commits.
    pub(crate) fn scoped_read_witness(&self) -> Result<Option<u64>, LiteError> {
        if crate::storage::snapshot_scope::in_snapshot_scope() {
            self.check_readable()?;
            Ok(None)
        } else {
            Ok(Some(self.read_witness()?))
        }
    }

    /// Verify a witness returned by [`Self::scoped_read_witness`].
    pub(crate) fn check_scoped_witness(&self, witness: Option<u64>) -> Result<(), LiteError> {
        if let Some(witness) = witness {
            self.check_witness(witness)?;
        }
        Ok(())
    }

    /// The receipt lease serializes reservations. Check both increments before storage I/O.
    pub(crate) fn begin_publication(&self) -> Result<u64, LiteError> {
        let mut state = self.state.lock_or_recover();
        if state.publication_epoch % 2 != 0 {
            return Err(publication_retry());
        }
        let completed =
            state
                .publication_epoch
                .checked_add(2)
                .ok_or_else(|| LiteError::Storage {
                    detail: "source publication epoch exhausted. Close and reopen the database"
                        .into(),
                })?;
        state.publication_epoch = completed - 1;
        self.changed.send_replace(state.active);
        Ok(completed)
    }

    pub(crate) fn end_publication(&self, completed: u64) {
        let mut state = self.state.lock_or_recover();
        state.publication_epoch = completed;
        self.changed.send_replace(state.active);
    }

    pub(crate) fn check_shutdown_available(&self) -> Result<(), LiteError> {
        let state = self.state.lock_or_recover();
        if let Some(detail) = &state.fence {
            return Err(LiteError::Storage {
                detail: detail.clone(),
            });
        }
        if !state.closed || state.active != 0 {
            return Err(LiteError::Backpressure {
                detail: "source commits must drain before shutdown admission".into(),
            });
        }
        Ok(())
    }

    pub(crate) async fn unavailable(&self) -> LiteError {
        let mut changes = self.changed.subscribe();
        loop {
            if let Err(error) = self.check_available() {
                return error;
            }
            let _ = changes.changed().await;
        }
    }

    pub(crate) async fn fenced(&self) -> LiteError {
        let mut changes = self.changed.subscribe();
        loop {
            if let Err(error) = self.check_readable() {
                return error;
            }
            let _ = changes.changed().await;
        }
    }

    pub(crate) fn check_available(&self) -> Result<(), LiteError> {
        let state = self.state.lock_or_recover();
        if let Some(detail) = &state.fence {
            return Err(LiteError::Storage {
                detail: detail.clone(),
            });
        }
        if state.closed {
            return Err(LiteError::Backpressure {
                detail: "source commits are closed. Reopen the database before writing".into(),
            });
        }
        Ok(())
    }

    /// Refuse every write admitted from here on. A read-only open calls this
    /// once its in-memory restore is done.
    pub(crate) fn refuse_writes(&self) {
        let mut state = self.state.lock_or_recover();
        state.read_only = true;
        self.changed.send_replace(state.active);
    }

    /// Whether this database refuses writes.
    pub(crate) fn is_read_only(&self) -> bool {
        self.state.lock_or_recover().read_only
    }

    /// The write admission check. Every write passes it before it changes
    /// memory or storage: source commits, text mutations, buffered KV writes,
    /// and array writes. `operation` names the refused write.
    /// A write inside a snapshot scope refuses here too.
    /// Whether commits are currently fenced due to an unrecoverable storage error.
    pub(crate) fn is_fenced(&self) -> bool {
        self.state.lock_or_recover().fence.is_some()
    }

    pub(crate) fn check_writable(&self, operation: &str) -> Result<(), LiteError> {
        self.check_available()?;
        if self.state.lock_or_recover().read_only {
            return Err(LiteError::ReadOnly {
                operation: operation.to_string(),
            });
        }
        crate::storage::snapshot_scope::refuse_write_in_scope(operation)
    }

    pub(crate) fn register(self: &Arc<Self>) -> Result<CommitRegistration, LiteError> {
        self.check_writable("source commit")?;
        let mut state = self.state.lock_or_recover();
        if state.closed || state.fence.is_some() {
            drop(state);
            self.check_available()?;
            return Err(LiteError::Backpressure {
                detail: "source commit admission changed. Retry the write".into(),
            });
        }
        state.active += 1;
        self.changed.send_replace(state.active);
        Ok(CommitRegistration(Arc::clone(self)))
    }

    pub(crate) fn fence(&self, detail: String) {
        let mut state = self.state.lock_or_recover();
        if state.fence.is_none() {
            state.fence = Some(detail);
        }
        self.changed.send_replace(state.active);
    }

    pub(crate) async fn closed(&self) {
        let mut changes = self.changed.subscribe();
        loop {
            if self.state.lock_or_recover().closed {
                return;
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }

    /// Seal new commits and wake retained unresolved work without awaiting it.
    pub(crate) fn signal_close(&self) {
        let mut state = self.state.lock_or_recover();
        state.closed = true;
        self.changed.send_replace(state.active);
    }

    /// Record a spawned commit task so `drain()` waits for it to exit and
    /// release any captured `Arc<S>` before `shutdown()` returns.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn track_task(&self, handle: crate::runtime::TaskHandle) {
        let mut state = self.state.lock_or_recover();
        state.tasks.retain(|task| !task.is_finished());
        state.tasks.push(handle);
    }

    pub(crate) async fn drain(&self) {
        let mut changes = self.changed.subscribe();
        self.signal_close();
        loop {
            if self.state.lock_or_recover().active == 0 {
                break;
            }
            if changes.changed().await.is_err() {
                break;
            }
        }
        #[cfg(not(target_arch = "wasm32"))]
        {
            let tasks = std::mem::take(&mut self.state.lock_or_recover().tasks);
            for mut task in tasks {
                let _ = task.join_within(crate::tasks::TASK_STOP_TIMEOUT).await;
            }
        }
    }
}

fn publication_retry() -> LiteError {
    LiteError::RetryableRefusal {
        detail: "source publication changed during the read. Retry the statement".into(),
    }
}

impl Drop for CommitRegistration {
    fn drop(&mut self) {
        let mut state = self.0.state.lock_or_recover();
        state.active -= 1;
        self.0.changed.send_replace(state.active);
    }
}

#[cfg(all(test, feature = "sql"))]
mod tests {
    use super::CriticalCommits;
    use std::sync::Arc;
    use std::time::Duration;

    #[test]
    fn a_read_only_registry_refuses_writes_and_keeps_reads() {
        let commits = Arc::new(CriticalCommits::default());
        assert!(commits.check_writable("put").is_ok());
        commits.refuse_writes();
        assert!(commits.is_read_only());
        assert!(matches!(
            commits.check_writable("put"),
            Err(crate::error::LiteError::ReadOnly { operation }) if operation == "put"
        ));
        assert!(matches!(
            commits.register().err(),
            Some(crate::error::LiteError::ReadOnly { .. })
        ));
        assert!(commits.check_available().is_ok());
        assert!(commits.check_readable().is_ok());
    }

    #[tokio::test]
    async fn drain_waits_for_owned_work_and_closes_new_registrations() {
        let commits = Arc::new(CriticalCommits::default());
        let registration = commits.register().unwrap();
        let mut drain = Box::pin(commits.drain());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut drain)
                .await
                .is_err()
        );
        assert!(commits.register().is_err());
        drop(registration);
        drain.await;
        assert!(commits.check_available().is_err());
    }

    #[tokio::test]
    async fn unavailable_state_retains_exact_error_until_reopen() {
        let commits = Arc::new(CriticalCommits::default());
        commits.fence("receipt unreadable. Reopen the database".into());
        assert!(
            commits
                .check_available()
                .unwrap_err()
                .to_string()
                .contains("receipt unreadable")
        );
        assert!(commits.register().is_err());
        commits.drain().await;
        assert!(CriticalCommits::default().check_available().is_ok());
    }

    #[tokio::test]
    async fn standalone_query_view_closes_after_its_last_shared_owner_drops() {
        let engine = crate::query::engine::test_engine().await;
        let commits = Arc::clone(&engine.fts_state.commits);
        let other_view = commits.owner();
        drop(engine);
        assert!(commits.check_available().is_ok());
        drop(other_view);
        commits.closed().await;
        assert!(commits.check_available().is_err());
    }

    #[tokio::test]
    async fn standalone_owner_drop_releases_retained_component_handles() {
        let engine = crate::query::engine::test_engine().await;
        let commits = Arc::clone(&engine.fts_state.commits);
        let retained_component = Arc::new(());
        let component = Arc::downgrade(&retained_component);
        let registration = commits.register().unwrap();
        commits.fence("receipt unreadable. Reopen the database".into());
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            commits.closed().await;
            drop(retained_component);
            drop(registration);
            let _ = send.send(());
        });
        assert!(component.upgrade().is_some());
        drop(engine);
        tokio::time::timeout(Duration::from_secs(1), receive)
            .await
            .unwrap()
            .unwrap();
        assert!(component.upgrade().is_none());
    }
    #[test]
    fn read_witness_rejects_in_progress_and_completed_publications() {
        let commits = CriticalCommits::default();
        let prior = commits.read_witness().unwrap();
        let completed = commits.begin_publication().unwrap();
        assert!(matches!(
            commits.read_witness(),
            Err(crate::error::LiteError::RetryableRefusal { .. })
        ));
        assert!(commits.check_witness(prior).is_err());
        assert!(
            commits.check_readable().is_ok(),
            "the owning writer retains component access"
        );
        commits.end_publication(completed);
        assert!(commits.check_witness(prior).is_err());
        assert!(
            commits
                .check_witness(commits.read_witness().unwrap())
                .is_ok()
        );
    }

    #[test]
    fn publication_epoch_exhaustion_precedes_io_and_preserves_readability() {
        let commits = CriticalCommits::default();
        commits.state.lock().unwrap().publication_epoch = u64::MAX - 1;
        assert!(commits.begin_publication().is_err());
        assert_eq!(commits.read_witness().unwrap(), u64::MAX - 1);
    }

    #[test]
    fn publication_cleanup_preserves_the_first_fence_reason() {
        let commits = CriticalCommits::default();
        let completed = commits.begin_publication().unwrap();
        commits.fence("exact receipt error".into());
        commits.fence("publication task ended".into());
        commits.end_publication(completed);
        assert!(
            commits
                .read_witness()
                .unwrap_err()
                .to_string()
                .contains("exact receipt error")
        );
    }
}
