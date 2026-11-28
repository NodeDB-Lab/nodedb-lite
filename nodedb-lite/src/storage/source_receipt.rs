//! Shared source receipt serialization and exact durable outcome checks.

use crate::{
    engine::fts::critical::CriticalCommits,
    error::LiteError,
    storage::{
        engine::{StorageEngine, WriteOp},
        publish_hook::{CommitId, PublishHook, publish_unnumbered},
    },
};
use nodedb_types::Namespace;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use tokio::sync::OwnedMutexGuard;

pub(crate) enum SourceOutcome {
    Committed,
    Absent(LiteError),
    Unknown(LiteError),
}
pub(crate) struct SourceReceipt {
    _lease: OwnedMutexGuard<()>,
    prior: Option<Vec<u8>>,
    expected: Vec<u8>,
    registry: Arc<CriticalCommits>,
    armed: AtomicBool,
    completed_epoch: u64,
    epoch_resolved: AtomicBool,
}
impl SourceReceipt {
    pub(crate) async fn prepare<S: StorageEngine>(
        storage: &S,
        registry: &Arc<CriticalCommits>,
    ) -> Result<Self, LiteError> {
        registry.check_available()?;
        let lease = tokio::select! {
            lease = Arc::clone(&registry.receipt_io).lock_owned() => lease,
            error = registry.unavailable() => return Err(error),
        };
        registry.check_available()?;
        let prior = storage
            .get(Namespace::Meta, b"source_commit_receipt")
            .await?;
        let expected = loop {
            let candidate = nodedb_types::id_gen::uuid_v7().into_bytes();
            if prior.as_ref() != Some(&candidate) {
                break candidate;
            }
        };
        let completed_epoch = registry.begin_publication()?;
        Ok(Self {
            _lease: lease,
            prior,
            expected,
            registry: Arc::clone(registry),
            armed: AtomicBool::new(false),
            completed_epoch,
            epoch_resolved: AtomicBool::new(false),
        })
    }
    pub(crate) fn write(&self) -> WriteOp {
        WriteOp::Put {
            ns: Namespace::Meta,
            key: b"source_commit_receipt".to_vec(),
            value: self.expected.clone(),
        }
    }
    pub(crate) async fn persist<S: StorageEngine>(
        &self,
        storage: &S,
        writes: &[WriteOp],
    ) -> SourceOutcome {
        self.persist_published(storage, writes, &mut NoPublish)
            .await
    }

    /// Persist `writes` with `hook` running at the storage publication point.
    ///
    /// A failed write resolves through the exact receipt row.
    /// A Committed result whose hook never ran runs both hooks here, outside any storage gate.
    /// Only engines without a publication point reach that path.
    /// The pagedb engine poisons its handle on a durable but unpublished commit, so its receipt read is Unknown.
    pub(crate) async fn persist_published<S: StorageEngine>(
        &self,
        storage: &S,
        writes: &[WriteOp],
        hook: &mut dyn PublishHook,
    ) -> SourceOutcome {
        self.armed.store(true, Ordering::Release);
        let error = match storage.batch_write_published(writes, hook).await {
            Ok(_) => return SourceOutcome::Committed,
            Err(error) => error,
        };
        match storage.get(Namespace::Meta, b"source_commit_receipt").await {
            Ok(Some(actual)) if actual == self.expected => {
                if !hook.ran() {
                    publish_unnumbered(hook);
                }
                SourceOutcome::Committed
            }
            Ok(actual) if actual == self.prior => SourceOutcome::Absent(error),
            actual => SourceOutcome::Unknown(LiteError::Storage {
                detail: format!(
                    "source commit receipt is unresolved after {error}: {actual:?}. Close and reopen before writing"
                ),
            }),
        }
    }
}

/// The hook [`SourceReceipt::persist`] runs: no publication work.
struct NoPublish;

impl PublishHook for NoPublish {
    fn at_publish(&mut self, _commit: CommitId) {}

    fn ran(&self) -> bool {
        false
    }
}

impl SourceReceipt {
    pub(crate) fn resolved(&self) {
        self.armed.store(false, Ordering::Release);
        if !self.epoch_resolved.swap(true, Ordering::AcqRel) {
            self.registry.end_publication(self.completed_epoch);
        }
    }
}
impl Drop for SourceReceipt {
    fn drop(&mut self) {
        if self.armed.load(Ordering::Acquire) {
            self.registry.fence("source task ended before durable publication resolved: close and reopen before writing".into());
        }
        if !self.epoch_resolved.swap(true, Ordering::AcqRel) {
            self.registry.end_publication(self.completed_epoch);
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "source_receipt_tests.rs"]
mod tests;
