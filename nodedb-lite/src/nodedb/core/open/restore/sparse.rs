// SPDX-License-Identifier: Apache-2.0

//! Sparse-vector inverted index restore.

use std::sync::Arc;

use nodedb_types::error::NodeDbResult;

use crate::storage::engine::StorageEngine;

use crate::nodedb::core::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Restore sparse-vector inverted indices from a persistent checkpoint,
    /// then apply the public source rows when the checkpoint is behind them.
    ///
    /// Only an absent checkpoint permits a rebuild from source documents.
    /// Corrupt checkpoints and source rows return errors without discarding
    /// manual indexes.
    pub(in crate::nodedb::core::open) async fn restore_sparse_indices(
        storage: &Arc<S>,
    ) -> NodeDbResult<(crate::engine::sparse_vector::SparseVectorManager, bool)> {
        let mut mgr = crate::engine::sparse_vector::SparseVectorManager::new();
        let present =
            match crate::engine::sparse_vector::checkpoint::restore_sparse(storage.as_ref()).await?
            {
                Some(indices) => {
                    mgr.load_checkpoint(indices);
                    true
                }
                None => false,
            };
        if !crate::engine::sparse_vector::trust::is_complete(storage.as_ref()).await? {
            mgr.apply_sources(
                crate::engine::sparse_vector::source::read_all(storage.as_ref()).await?,
            );
            if present {
                mgr.set_needs_complete(true);
            }
        }
        Ok((mgr, present))
    }
}
