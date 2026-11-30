// SPDX-License-Identifier: Apache-2.0

//! The snapshot read that storage reads on this task route through.
//!
//! Inside [`with_snapshot_scope`], each latest-state `StorageEngine` read of the pinned store reads the pinned commit.
//! A read of another store reads its latest commit.
//! [`unscoped`] runs work that fills shared state, so it reads the latest commit.
//! A spawned task starts outside any scope. Pass it the pin and enter a scope there.
//! A write inside a scope refuses.

use std::future::Future;

use crate::error::LiteError;
use crate::storage::pinned_read::SharedPin;

tokio::task_local! {
    static SNAPSHOT_SCOPE: Option<SharedPin>;
}

/// Run `read` with storage reads of `pin`'s store at `pin`'s commit. An inner scope shadows an outer one.
#[cfg(test)]
pub(crate) async fn with_snapshot_scope<F: Future>(pin: SharedPin, read: F) -> F::Output {
    SNAPSHOT_SCOPE.scope(Some(pin), read).await
}

/// Run `work` with storage reads at the latest commit, inside a scope or not.
pub(crate) async fn unscoped<F: Future>(work: F) -> F::Output {
    SNAPSHOT_SCOPE.scope(None, work).await
}

/// The pin of the scope this task runs in. `None` outside a scope and inside [`unscoped`].
pub(crate) fn scoped_pin() -> Option<SharedPin> {
    SNAPSHOT_SCOPE.try_with(Option::clone).ok().flatten()
}

/// Whether this task runs inside a snapshot scope.
pub(crate) fn in_snapshot_scope() -> bool {
    SNAPSHOT_SCOPE.try_with(Option::is_some).unwrap_or(false)
}

/// Fail with [`LiteError::SnapshotExpired`] if this task runs in an expired snapshot scope.
pub(crate) fn check_scoped_active() -> Result<(), LiteError> {
    match scoped_pin() {
        Some(pin) => pin.check_active(),
        None => Ok(()),
    }
}

/// Refuse `operation` inside a snapshot scope.
pub(crate) fn refuse_write_in_scope(operation: &str) -> Result<(), LiteError> {
    let Some(pin) = scoped_pin() else {
        return Ok(());
    };
    Err(LiteError::BadRequest {
        detail: format!(
            "{operation} refused inside a snapshot read at commit {}: run the write outside the snapshot scope",
            pin.commit().value()
        ),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pinned_read::PinnedRead;
    use crate::storage::publish_hook::CommitId;
    use crate::storage::snapshot::SnapshotCore;

    #[tokio::test]
    async fn the_scope_survives_await_and_ends_with_its_future() {
        assert!(scoped_pin().is_none());
        assert!(!in_snapshot_scope());
        let pin = SharedPin::new(PinnedRead::unpinned(
            SnapshotCore::for_tests().capture(CommitId::new(4)),
        ));
        with_snapshot_scope(pin, async {
            tokio::task::yield_now().await;
            assert_eq!(scoped_pin().map(|pin| pin.commit()), Some(CommitId::new(4)));
            assert!(in_snapshot_scope());
            unscoped(async {
                tokio::task::yield_now().await;
                assert!(!in_snapshot_scope());
                assert!(scoped_pin().is_none());
                assert!(refuse_write_in_scope("put").is_ok());
            })
            .await;
            assert!(matches!(
                refuse_write_in_scope("put"),
                Err(LiteError::BadRequest { .. })
            ));
        })
        .await;
        assert!(!in_snapshot_scope());
        assert!(refuse_write_in_scope("put").is_ok());
    }
}
