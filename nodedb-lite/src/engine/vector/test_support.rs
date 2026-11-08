// SPDX-License-Identifier: Apache-2.0

//! Checked vector configuration and checkpoint setup for engine fixtures.

use super::{VectorIndexKey, VectorState, durable::StoredVectorConfig};
use crate::{nodedb::LockExt, storage::engine::StorageEngine};

pub(crate) fn configure_graph<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) {
    let config = {
        let indices = state.hnsw_indices.lock_or_recover();
        let index = indices.get(key).expect("fixture index");
        StoredVectorConfig::new(
            index.dim(),
            index.params().clone(),
            state.per_index_config.lock_or_recover().get(key).cloned(),
        )
        .expect("fixture config")
    };
    config.publish(state, key);
    super::durable::mark_graph_current(state, key);
}

pub(crate) async fn persist_graph<S: StorageEngine>(state: &VectorState<S>, key: &VectorIndexKey) {
    let checkpoint = {
        let indices = state.hnsw_indices.lock_or_recover();
        super::checkpoint::prepare_checkpoint(
            state,
            key,
            indices.get(key).expect("fixture index"),
            false,
        )
        .expect("fixture checkpoint")
    };
    state
        .storage
        .batch_write(&checkpoint.ops)
        .await
        .expect("fixture writes");
    checkpoint.publish(state, key);
}
