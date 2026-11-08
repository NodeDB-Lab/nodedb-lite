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
}

pub(crate) struct CriticalCommits {
    state: Mutex<State>,
    changed: watch::Sender<usize>,
    pub(crate) receipt_io: Arc<tokio::sync::Mutex<()>>,
}

impl Default for CriticalCommits {
    fn default() -> Self {
        Self {
            state: Mutex::new(State::default()),
            changed: watch::channel(0).0,
            receipt_io: Arc::new(tokio::sync::Mutex::new(())),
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

    pub(crate) fn register(self: &Arc<Self>) -> Result<CommitRegistration, LiteError> {
        self.check_available()?;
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
        state.fence = Some(detail);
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

    pub(crate) async fn drain(&self) {
        let mut changes = self.changed.subscribe();
        self.signal_close();
        loop {
            if self.state.lock_or_recover().active == 0 {
                return;
            }
            if changes.changed().await.is_err() {
                return;
            }
        }
    }
}

impl Drop for CommitRegistration {
    fn drop(&mut self) {
        let mut state = self.0.state.lock_or_recover();
        state.active -= 1;
        self.0.changed.send_replace(state.active);
    }
}

#[cfg(test)]
mod tests {
    use super::CriticalCommits;
    use std::sync::Arc;
    use std::time::Duration;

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
}
