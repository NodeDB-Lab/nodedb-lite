// SPDX-License-Identifier: Apache-2.0
//! Vector sources of several indexes that commit in one storage batch.
use super::{PreparedVectorSource, VectorPreparationLease, VectorSourceMutation};
use crate::{
    engine::{
        fts::{coordinator::TextMutationPermit, critical::CriticalCommits},
        vector::{VectorIndexKey, VectorState},
    },
    error::LiteError,
    nodedb::LockExt,
    storage::{
        engine::{StorageEngine, WriteOp},
        source_commit::OwnedPreparedSource,
    },
};
use std::sync::Arc;

/// Prepared vector sources under one lease, with their combined batch writes.
pub(crate) struct PreparedVectorGroup<S: StorageEngine> {
    state: Arc<VectorState<S>>,
    lease: VectorPreparationLease,
    sources: Vec<PreparedVectorSource<S>>,
    writes: Vec<WriteOp>,
}

impl<S: StorageEngine> PreparedVectorGroup<S> {
    /// Take the vector lease. Every source of the group prepares under it.
    pub(crate) async fn begin(state: &Arc<VectorState<S>>) -> Self {
        Self {
            state: Arc::clone(state),
            lease: state.prepare_source_lease().await,
            sources: Vec::new(),
            writes: Vec::new(),
        }
    }

    /// A group that prepares under `lease`, which the caller already holds.
    ///
    /// A transaction block takes the lease at its first vector write and
    /// prepares every staged index under it at COMMIT.
    pub(crate) fn with_lease(state: &Arc<VectorState<S>>, lease: VectorPreparationLease) -> Self {
        Self {
            state: Arc::clone(state),
            lease,
            sources: Vec::new(),
            writes: Vec::new(),
        }
    }

    /// Prepare `mutations` of `key`. `reset` restarts the graph empty, which needs no live binding left.
    pub(crate) async fn push(
        &mut self,
        key: VectorIndexKey,
        mutations: Vec<VectorSourceMutation>,
        reset: bool,
    ) -> Result<(), LiteError> {
        let primary = self
            .state
            .per_index_config
            .lock_or_recover()
            .get(&key)
            .cloned();
        self.push_configured(key, mutations, primary, reset).await
    }

    /// [`Self::push`] under the index config `primary`. `None` leaves the
    /// index without a vector-primary config.
    pub(crate) async fn push_configured(
        &mut self,
        key: VectorIndexKey,
        mutations: Vec<VectorSourceMutation>,
        primary: Option<nodedb_types::collection_config::VectorPrimaryConfig>,
        reset: bool,
    ) -> Result<(), LiteError> {
        let mut source = PreparedVectorSource::prepare(
            Arc::clone(&self.state),
            self.lease.clone(),
            key,
            mutations,
            primary,
        )
        .await?;
        if reset {
            source.reset_empty()?;
        }
        self.writes.extend(source.take_writes());
        self.sources.push(source);
        Ok(())
    }

    /// The batch writes, the publications and the lease, for a commit that carries more writes.
    pub(crate) fn into_parts(
        self,
    ) -> (
        Vec<WriteOp>,
        Vec<PreparedVectorSource<S>>,
        VectorPreparationLease,
    ) {
        (self.writes, self.sources, self.lease)
    }

    /// Whether the group prepared no source.
    pub(crate) fn is_empty(&self) -> bool {
        self.sources.is_empty()
    }

    /// Commit the group alone in one batch under `permit`, then change each live graph in place.
    ///
    /// The commit publishes every ordinal drawn under `permit` so far.
    /// The caller draws no ordinal for a later commit before this one.
    pub(crate) async fn commit(
        self,
        registry: Arc<CriticalCommits>,
        permit: &TextMutationPermit,
    ) -> Result<(), LiteError> {
        if self.sources.is_empty() {
            return Ok(());
        }
        let storage = Arc::clone(&self.state.storage);
        let (writes, publication, lease) = self.into_parts();
        OwnedPreparedSource {
            storage,
            registry,
            writes,
            publication,
            #[cfg(not(target_arch = "wasm32"))]
            queues: Vec::new(),
            guards: vec![Box::new(lease)],
        }
        .execute_admitted(permit)
        .await
    }
}

/// Whether `key` names a configured index, in memory or on disk.
///
/// A removal from an index that was never configured holds no source row to remove.
pub(crate) async fn index_configured<S: StorageEngine>(
    state: &VectorState<S>,
    key: &VectorIndexKey,
) -> Result<bool, LiteError> {
    if state.index_configs.lock_or_recover().contains_key(key) {
        return Ok(true);
    }
    Ok(
        crate::engine::vector::durable::load_config(state.storage.as_ref(), key)
            .await?
            .is_some(),
    )
}
