// SPDX-License-Identifier: Apache-2.0

//! Source-write admission and sticky text-checkpoint trust.

use std::sync::atomic::Ordering;
use std::sync::{Arc, Weak};

use tokio::sync::OwnedMutexGuard;

use super::state::FtsState;
use crate::error::{LiteError, TxnError};
use crate::storage::snapshot::OrdinalDraws;

/// Exclusive admission shared by admitted helpers and checkpoint writers.
#[derive(Clone)]
pub(crate) struct TextMutationPermit {
    hold: Arc<AdmissionHold>,
}

/// One held admission and the ordinals drawn under it.
struct AdmissionHold {
    draws: Arc<OrdinalDraws>,
    _gate: OwnedMutexGuard<()>,
}

impl Drop for AdmissionHold {
    /// Publish the draws no hooked commit published. The gate releases after this body.
    fn drop(&mut self) {
        self.draws.publish();
    }
}

/// The identity of one admission, held without holding the admission.
///
/// Every clone of a permit shares one admission. A reference never keeps the
/// mutation gate locked.
#[derive(Clone)]
pub(crate) struct AdmissionRef(Weak<AdmissionHold>);

impl TextMutationPermit {
    /// The identity of this permit's admission.
    pub(crate) fn admission(&self) -> AdmissionRef {
        AdmissionRef(Arc::downgrade(&self.hold))
    }

    /// The ordinals drawn under this admission.
    pub(crate) fn draws(&self) -> &Arc<OrdinalDraws> {
        &self.hold.draws
    }
}

impl AdmissionRef {
    /// Whether `permit` is a clone of the admission this reference names.
    pub(crate) fn admits(&self, permit: &TextMutationPermit) -> bool {
        Weak::ptr_eq(&self.0, &Arc::downgrade(&permit.hold))
    }
}

/// A source mutation marks checkpoint trust false unless it finishes successfully.
pub(crate) struct TextMutationGuard {
    state: Arc<FtsState>,
    permit: TextMutationPermit,
    armed: bool,
}

impl FtsState {
    pub(crate) async fn admit_mutation(self: &Arc<Self>) -> Result<TextMutationGuard, LiteError> {
        Ok(self.mutation_guard(self.admit_exclusive().await?))
    }

    /// Transfer owned admission into a source-write guard inside durable work.
    pub(crate) fn mutation_guard(
        self: &Arc<Self>,
        permit: TextMutationPermit,
    ) -> TextMutationGuard {
        TextMutationGuard {
            state: self.clone(),
            permit,
            armed: true,
        }
    }

    pub(crate) fn try_admit_mutation(
        self: &Arc<Self>,
        operation: &str,
    ) -> Result<TextMutationGuard, LiteError> {
        self.refuse_own_block()?;
        self.commits.check_writable(operation)?;
        let permit = self.mutation_gate.clone().try_lock_owned().map_err(|_| LiteError::Backpressure {
            detail: format!("text mutation admission busy for '{operation}': retry after the current mutation"),
        })?;
        self.commits.check_available()?;
        Ok(TextMutationGuard {
            state: self.clone(),
            permit: self.hold_admission(permit),
            armed: true,
        })
    }

    /// Admit one write. A read-only database refuses here, before any
    /// memory or storage changes.
    pub(crate) async fn admit_exclusive(self: &Arc<Self>) -> Result<TextMutationPermit, LiteError> {
        self.refuse_own_block()?;
        self.commits.check_writable("write")?;
        let permit = tokio::select! {
            error = self.commits.unavailable() => return Err(error),
            permit = self.mutation_gate.clone().lock_owned() => permit,
        };
        self.commits.check_available()?;
        Ok(self.hold_admission(permit))
    }

    /// Try to admit one exclusive write without waiting on an active or queued holder.
    ///
    /// Returns `Ok(None)` when another writer holds or claims `mutation_gate`.
    pub(crate) fn try_admit_exclusive(
        self: &Arc<Self>,
    ) -> Result<Option<TextMutationPermit>, LiteError> {
        self.refuse_own_block()?;
        self.commits.check_writable("write")?;
        let Ok(permit) = self.mutation_gate.clone().try_lock_owned() else {
            return Ok(None);
        };
        self.commits.check_available()?;
        Ok(Some(self.hold_admission(permit)))
    }

    pub(crate) async fn admit_shutdown_exclusive(
        self: &Arc<Self>,
    ) -> Result<TextMutationPermit, LiteError> {
        self.refuse_own_block()?;
        self.commits.check_shutdown_available()?;
        let permit = tokio::select! {
            error = self.commits.fenced() => return Err(error),
            permit = self.mutation_gate.clone().lock_owned() => permit,
        };
        self.commits.check_shutdown_available()?;
        Ok(self.hold_admission(permit))
    }

    /// The permit of an admission that holds `gate`. Its draws publish to this store's clock.
    fn hold_admission(&self, gate: OwnedMutexGuard<()>) -> TextMutationPermit {
        let draws = Arc::new(OrdinalDraws::new(Arc::clone(&self.commits.snapshots)));
        TextMutationPermit {
            hold: Arc::new(AdmissionHold { draws, _gate: gate }),
        }
    }

    /// Persist collection deletion policy before its source metadata changes.
    #[cfg(feature = "fts")]
    pub(crate) async fn persist_collection_tombstone<S: crate::storage::engine::StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
        _permit: &TextMutationPermit,
    ) -> Result<(), LiteError> {
        let (record, replacement) = {
            let manager = self.manager.lock().map_err(|_| LiteError::LockPoisoned)?;
            let record = manager.next_declaration_record(collection, &None)?;
            let replacement = manager.begin_replacement(collection, record.clone())?;
            (record, replacement)
        };
        super::checkpoint::persist_checkpoint_incomplete(storage).await?;
        super::catalog::persist_declaration_tombstone(storage, collection, record.revision).await?;
        self.manager
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .publish_replacement(replacement)
    }

    /// Refuse an admission that the calling code's own open block blocks.
    ///
    /// The block holds the gate until it ends, and only its driver can end
    /// it. A wait on the driver's own task never ends, so it fails here.
    /// An admission from any other task waits for the block.
    fn refuse_own_block(&self) -> Result<(), LiteError> {
        if self.block_owner.is_caller() {
            return Err(TxnError::WriteOutsideBlock.into());
        }
        Ok(())
    }

    #[cfg(feature = "fts")]
    pub(crate) fn checkpoint_trusted(&self) -> bool {
        self.checkpoint_trusted.load(Ordering::Acquire)
    }

    /// Keep the stored text checkpoint incomplete, so the next open rebuilds text from stored rows.
    pub(crate) fn distrust_checkpoint(&self) {
        #[cfg(feature = "fts")]
        self.checkpoint_trusted.store(false, Ordering::Release);
    }

    /// Only successful full startup recovery restores trust.
    pub(crate) fn mark_checkpoint_trusted(&self) {
        #[cfg(feature = "fts")]
        self.checkpoint_trusted.store(true, Ordering::Release);
    }
}

impl TextMutationGuard {
    pub(crate) fn permit(&self) -> &TextMutationPermit {
        &self.permit
    }

    pub(crate) fn finish<T, E>(mut self, result: Result<T, E>) -> Result<T, E> {
        if result.is_ok() {
            self.armed = false;
        }
        result
    }
}

impl Drop for TextMutationGuard {
    fn drop(&mut self) {
        if self.armed {
            #[cfg(feature = "fts")]
            self.state
                .checkpoint_trusted
                .store(false, Ordering::Release);
        }
    }
}

#[cfg(all(test, feature = "fts"))]
mod tests {
    use super::FtsState;
    use crate::error::LiteError;
    use std::sync::Arc;

    fn state() -> Arc<FtsState> {
        let state = Arc::new(FtsState::new(crate::engine::fts::manager::test_governor()));
        state.mark_checkpoint_trusted();
        state
    }

    #[tokio::test]
    async fn mutation_error_and_cancelled_guard_keep_distrust_sticky() {
        let state = state();
        let guard = state.admit_mutation().await.unwrap();
        assert!(guard.finish::<(), _>(Err("operation error")).is_err());
        assert!(!state.checkpoint_trusted());
        state
            .admit_mutation()
            .await
            .unwrap()
            .finish::<(), ()>(Ok(()))
            .unwrap();
        assert!(!state.checkpoint_trusted());
        state.mark_checkpoint_trusted();
        drop(state.admit_mutation().await.unwrap());
        assert!(!state.checkpoint_trusted());
    }

    #[tokio::test]
    async fn synchronous_busy_admission_preserves_trust() {
        let state = state();
        let permit = state.admit_exclusive().await.unwrap();
        assert!(matches!(
            state.try_admit_mutation("bulk update"),
            Err(LiteError::Backpressure { .. })
        ));
        assert!(state.checkpoint_trusted());
        drop(permit);
        state
            .try_admit_mutation("bulk update")
            .unwrap()
            .finish::<(), ()>(Ok(()))
            .unwrap();
        assert!(state.checkpoint_trusted());
    }

    #[tokio::test]
    async fn asynchronous_mutation_waits_for_exclusive_admission() {
        let state = state();
        let permit = state.admit_exclusive().await.unwrap();
        let mut admission = Box::pin(state.admit_mutation());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(10), &mut admission)
                .await
                .is_err()
        );
        assert!(state.checkpoint_trusted());
        drop(permit);
        let guard = admission.await.unwrap();
        let _borrowed = guard.permit();
        guard.finish::<(), ()>(Ok(())).unwrap();
        assert!(state.checkpoint_trusted());
    }
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn cancelled_task_marks_distrust_before_releasing_admission() {
        let state = state();
        let owned = state.clone();
        let (entered, ready) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            let guard = owned.admit_mutation().await.unwrap();
            entered.send(()).unwrap();
            std::future::pending::<()>().await;
            guard.finish::<(), ()>(Ok(())).unwrap();
        });
        ready.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!state.checkpoint_trusted());
        state
            .try_admit_mutation("after cancellation")
            .unwrap()
            .finish::<(), ()>(Ok(()))
            .unwrap();
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn the_driver_of_an_open_block_is_refused_and_another_task_waits() {
        use crate::error::TxnError;
        let state = state();
        let guard = state.admit_mutation().await.unwrap();
        state.block_owner.claim();
        assert!(matches!(
            state.admit_exclusive().await,
            Err(LiteError::Transaction(TxnError::WriteOutsideBlock))
        ));
        assert!(matches!(
            state.try_admit_mutation("put"),
            Err(LiteError::Transaction(TxnError::WriteOutsideBlock))
        ));
        let other = state.clone();
        let waiter = tokio::spawn(async move { other.admit_exclusive().await.map(drop) });
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        assert!(!waiter.is_finished());
        state.block_owner.release();
        guard.finish::<(), ()>(Ok(())).unwrap();
        waiter.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn source_fence_rejects_new_admission_and_wakes_queued_writes() {
        use std::time::Duration;
        let state = state();
        let permit = state.admit_exclusive().await.unwrap();
        let mut first = Box::pin(state.admit_mutation());
        let mut second = Box::pin(state.admit_exclusive());
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut first)
                .await
                .is_err()
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut second)
                .await
                .is_err()
        );
        state
            .commits
            .fence("receipt unreadable. Reopen the database".into());
        let first = tokio::time::timeout(Duration::from_secs(1), first)
            .await
            .unwrap();
        let second = tokio::time::timeout(Duration::from_secs(1), second)
            .await
            .unwrap();
        assert!(
            matches!(first, Err(LiteError::Storage { ref detail }) if detail.contains("receipt unreadable"))
        );
        assert!(
            matches!(second, Err(LiteError::Storage { ref detail }) if detail.contains("receipt unreadable"))
        );
        assert!(matches!(
            state.try_admit_mutation("write"),
            Err(LiteError::Storage { .. })
        ));
        assert!(matches!(
            state.admit_mutation().await,
            Err(LiteError::Storage { .. })
        ));
        drop(permit);
        assert!(matches!(
            state.admit_exclusive().await,
            Err(LiteError::Storage { .. })
        ));
    }

    #[tokio::test]
    async fn healthy_shutdown_admission_requires_drain_and_preserves_source_fence() {
        let state = state();
        assert!(state.admit_shutdown_exclusive().await.is_err());
        state.commits.drain().await;
        assert!(state.admit_exclusive().await.is_err());
        let permit = state.admit_shutdown_exclusive().await.unwrap();
        assert!(state.commits.check_readable().is_ok());
        drop(permit);
        state
            .commits
            .fence("receipt unreadable. Reopen the database".into());
        assert!(matches!(
            state.admit_shutdown_exclusive().await,
            Err(LiteError::Storage { .. })
        ));
    }

    /// A draw stays off the published clock while its admission is held.
    #[tokio::test]
    async fn a_released_admission_publishes_its_draws() {
        let state = state();
        let start = state.commits.snapshots.horizon();
        let permit = state.admit_exclusive().await.unwrap();
        let drawn = crate::runtime::next_system_ordinal(permit.ordinal_admission());
        assert!(drawn > start);
        assert_eq!(state.commits.snapshots.horizon(), start);
        let clone = permit.clone();
        drop(permit);
        assert_eq!(
            state.commits.snapshots.horizon(),
            start,
            "a live clone keeps the admission"
        );
        drop(clone);
        assert_eq!(state.commits.snapshots.horizon(), drawn);
    }

    #[tokio::test]
    async fn draws_of_one_store_never_reach_another() {
        let one = state();
        let other = state();
        let other_start = other.commits.snapshots.horizon();
        let permit = one.admit_exclusive().await.unwrap();
        let drawn = crate::runtime::next_system_ordinal(permit.ordinal_admission());
        drop(permit);
        assert_eq!(one.commits.snapshots.horizon(), drawn);
        assert_eq!(other.commits.snapshots.horizon(), other_start);
    }

    #[tokio::test]
    async fn try_admit_exclusive_yields_to_held_or_queued_admission() {
        use std::task::Poll;

        let state = state();
        let permit = state.try_admit_exclusive().unwrap().unwrap();
        assert!(state.try_admit_exclusive().unwrap().is_none());

        let mut queued = Box::pin(state.admit_exclusive());
        std::future::poll_fn(|cx| {
            assert!(queued.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;

        drop(permit);
        assert!(state.try_admit_exclusive().unwrap().is_none());

        drop(queued.await.unwrap());
        assert!(state.try_admit_exclusive().unwrap().is_some());

        state.commits.fence("fenced".into());
        assert!(matches!(
            state.try_admit_exclusive(),
            Err(LiteError::Storage { .. })
        ));
    }
}
