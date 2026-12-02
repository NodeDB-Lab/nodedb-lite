// SPDX-License-Identifier: Apache-2.0

//! Checked spatial state restoration before startup writes.

use std::sync::Arc;

use nodedb_mem::ScopedMemory;
use nodedb_types::error::NodeDbResult;

use crate::engine::spatial::{SpatialIndexManager, checkpoint};
use crate::nodedb::core::types::NodeDbLite;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    pub(in crate::nodedb::core::open) async fn restore_spatial_indices(
        storage: &Arc<S>,
        memory: &ScopedMemory,
    ) -> NodeDbResult<(SpatialIndexManager, bool)> {
        let restored = checkpoint::restore_spatial(storage.as_ref(), memory).await?;
        let present = restored.checkpoint_present;
        Ok((
            SpatialIndexManager::from_restored(restored, memory.clone()),
            present,
        ))
    }
}
