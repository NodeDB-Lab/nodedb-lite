// SPDX-License-Identifier: Apache-2.0

//! One source participant owns the durable lease and ordered staged prefix.

use super::{
    PendingFtsOperation, PreparedFtsEntries,
    recovery::HIGH_WATER_KEY,
    state::{Shared, index},
    types::invalid,
};
use crate::{
    error::LiteError,
    nodedb::lock_ext::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;
use std::{collections::BTreeSet, sync::Arc};
use tokio::sync::OwnedMutexGuard;

/// The source envelope retains this participant until its durable outcome resolves.
#[must_use]
pub struct FtsPreparedBatch<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) shared: Arc<Shared>,
    _lease: OwnedMutexGuard<()>,
    contributions: Vec<PreparedFtsEntries<S>>,
    staged: Vec<PendingFtsOperation>,
    writes: Vec<WriteOp>,
    next_counts: [u64; 2],
    pub(super) prior_high_water: Option<Vec<u8>>,
    pub(super) high_water: Vec<u8>,
    armed: bool,
}
impl<S: StorageEngine> FtsPreparedBatch<S> {
    pub async fn bind(
        contributions: Vec<PreparedFtsEntries<S>>,
    ) -> Result<Option<Self>, LiteError> {
        let Some(first) = contributions.first() else {
            return Ok(None);
        };
        let storage = Arc::clone(&first.storage);
        let shared = Arc::clone(&first.shared);
        Self::bind_owned(storage, shared, contributions, None)
            .await
            .map(|(batch, _)| Some(batch))
    }

    /// Bind `contributions` to the queue `shared`. With `purge`, the batch
    /// also drops each index entry of that `(collection, doc_id)` that never
    /// left the device. Returns the batch and the entries it drops.
    pub(super) async fn bind_owned(
        storage: Arc<S>,
        shared: Arc<Shared>,
        contributions: Vec<PreparedFtsEntries<S>>,
        purge: Option<(&str, &str)>,
    ) -> Result<(Self, u64), LiteError> {
        if contributions
            .iter()
            .any(|entry| !Arc::ptr_eq(&entry.shared, &shared))
        {
            return Err(invalid("source contributions belong to different queues"));
        }
        let ids: BTreeSet<_> = contributions
            .iter()
            .flat_map(|entry| entry.operations.iter().map(PendingFtsOperation::batch_id))
            .collect();
        // A purge reaches every staged entry, as a spill does.
        let maximum = if purge.is_some() {
            u64::MAX
        } else {
            ids.last().copied().unwrap_or(0)
        };
        loop {
            let changed = shared.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            let lease = Arc::clone(&shared.io).lock_owned().await;
            let blocked = {
                let state = shared.state.lock_or_recover();
                state.check()?;
                state
                    .private
                    .iter()
                    .any(|id| *id < maximum && !ids.contains(id))
            };
            if blocked {
                drop(lease);
                changed.await;
                continue;
            }
            super::FtsOutbound {
                storage: Arc::clone(&storage),
                shared: Arc::clone(&shared),
            }
            .refresh_dirty()
            .await?;
            let durable = match purge {
                Some((collection, doc_id)) => {
                    super::purge::unsent_durable(&*storage, &shared, collection, doc_id).await?
                }
                None => Vec::new(),
            };
            let (mut batch, staged) = Self::capture_purging(
                storage,
                Arc::clone(&shared),
                lease,
                contributions,
                maximum,
                purge,
            )?;
            let dropped = staged.saturating_add(batch.remove_durable(durable)?);
            return Ok((batch, dropped));
        }
    }
    pub(super) fn capture(
        storage: Arc<S>,
        shared: Arc<Shared>,
        lease: OwnedMutexGuard<()>,
        contributions: Vec<PreparedFtsEntries<S>>,
        maximum: u64,
    ) -> Result<Self, LiteError> {
        Self::capture_purging(storage, shared, lease, contributions, maximum, None)
            .map(|(batch, _)| batch)
    }

    /// [`Self::capture`] that leaves out each staged index entry of `purge`.
    /// The entry still leaves staging at publication. Returns the entries left out.
    fn capture_purging(
        storage: Arc<S>,
        shared: Arc<Shared>,
        lease: OwnedMutexGuard<()>,
        contributions: Vec<PreparedFtsEntries<S>>,
        maximum: u64,
        purge: Option<(&str, &str)>,
    ) -> Result<(Self, u64), LiteError> {
        let (staged, prior_high_water, high_water, mut next_counts) = {
            let state = shared.state.lock_or_recover();
            state.check()?;
            let owned: BTreeSet<_> = contributions
                .iter()
                .flat_map(|entry| entry.operations.iter().map(PendingFtsOperation::batch_id))
                .collect();
            let barrier = state
                .private
                .iter()
                .find(|id| !owned.contains(id))
                .copied()
                .unwrap_or(u64::MAX);
            let staged = state
                .staged
                .iter()
                .take_while(|op| op.batch_id() <= maximum && op.batch_id() < barrier)
                .cloned()
                .collect::<Vec<_>>();
            let highest = state.next_batch - 1;
            (
                staged,
                state.high_water.clone(),
                highest.to_be_bytes().to_vec(),
                state.durable,
            )
        };
        let mut operations = staged.iter().collect::<Vec<_>>();
        operations.extend(
            contributions
                .iter()
                .flat_map(|entry| entry.operations.iter()),
        );
        operations.sort_unstable_by_key(|operation| operation.batch_id());
        let mut writes = Vec::with_capacity(operations.len() + 1);
        let mut dropped = 0u64;
        for operation in operations {
            if let (Some(purged), PendingFtsOperation::Index { entry, .. }) = (purge, operation)
                && (entry.collection.as_str(), entry.doc_id.as_str()) == purged
            {
                dropped = dropped.saturating_add(1);
                continue;
            }
            let kind = index(operation.namespace())?;
            next_counts[kind] = next_counts[kind]
                .checked_add(1)
                .ok_or_else(|| invalid("pending count exceeds u64"))?;
            writes.push(WriteOp::Put {
                ns: operation.namespace(),
                key: operation.durable_key().to_vec(),
                value: operation.encode()?,
            });
        }
        if high_water.as_slice() != [0; 8] {
            writes.push(WriteOp::Put {
                ns: Namespace::Meta,
                key: HIGH_WATER_KEY.to_vec(),
                value: high_water.clone(),
            });
        }
        let batch = Self {
            storage,
            shared,
            _lease: lease,
            contributions,
            staged,
            writes,
            next_counts,
            prior_high_water,
            high_water,
            armed: false,
        };
        Ok((batch, dropped))
    }

    /// Remove the durable index entries at `keys`, which never left the
    /// device. Returns the entries removed.
    fn remove_durable(&mut self, keys: Vec<Vec<u8>>) -> Result<u64, LiteError> {
        let removed =
            u64::try_from(keys.len()).map_err(|_| invalid("purged entry count exceeds u64"))?;
        self.next_counts[0] = self.next_counts[0]
            .checked_sub(removed)
            .ok_or_else(|| invalid("pending index count is below the entries a purge removes"))?;
        self.writes
            .extend(keys.into_iter().map(|key| WriteOp::Delete {
                ns: Namespace::FtsIndexPending,
                key,
            }));
        Ok(removed)
    }
    pub fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }
    /// Arm before the first source storage await. Unwinding keeps the queue fenced.
    pub fn before_io(&mut self) {
        self.armed = true;
    }
    /// Publish after all source candidates publish. No storage or fallible work remains.
    pub fn publish(mut self) {
        #[cfg(test)]
        {
            let hook = self.shared.publication_hook.lock_or_recover().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        let mut state = self.shared.state.lock_or_recover();
        state.durable = self.next_counts;
        if self.high_water.as_slice() != [0; 8] {
            state.high_water = Some(std::mem::take(&mut self.high_water));
        }
        for operation in &self.staged {
            if state
                .staged
                .front()
                .is_some_and(|front| front.batch_id() == operation.batch_id())
            {
                state.staged.pop_front();
                if let Ok(kind) = index(operation.namespace()) {
                    state.volatile[kind] -= 1;
                }
            }
        }
        self.shared.sync_full(&state);
        drop(state);
        for contribution in &mut self.contributions {
            contribution.release();
        }
        self.armed = false;
        self.shared.changed.notify_waiters();
    }
    pub fn abort(mut self) {
        self.armed = false;
    }
    pub fn fence_unknown(&mut self) {
        self.armed = true;
        self.shared.state.lock_or_recover().fence = Some("FTS source storage outcome is unresolved; close and reopen before writing or syncing text".into());
    }
    /// Release sealed unknown resources without publishing source or queue candidates.
    pub fn abandon(mut self) {
        let mut state = self.shared.state.lock_or_recover();
        if !state.sealed {
            state.fence = Some(
                "FTS unknown source participant abandoned before close; reopen before writing text"
                    .into(),
            );
        }
        self.armed = false;
    }
}
impl<S: StorageEngine> Drop for FtsPreparedBatch<S> {
    fn drop(&mut self) {
        if self.armed {
            self.shared.state.lock_or_recover().fence = Some("FTS durable IO stopped before its outcome resolved; close and reopen before writing or syncing text".into());
            self.shared.changed.notify_waiters();
        }
    }
}
