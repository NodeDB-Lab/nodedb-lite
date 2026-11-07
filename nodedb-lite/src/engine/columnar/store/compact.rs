// SPDX-License-Identifier: Apache-2.0

//! Version purge and segment compaction.
//!
//! A purge removes every row version no read at or above its horizon sees.
//! A compaction then rewrites each segment whose purged rows pass the
//! delete-ratio threshold. History rows stay with their stamps. The new
//! bytes go to a fresh blob, and one batch switches the segment list and
//! the engine state to it. A crash before that batch leaves the old segment
//! in force.

use super::segments::{
    columnar_err_to_lite, load_segment_bytes, remove_segment_bytes, store_segment_bytes,
};
use super::state::{ColumnarEngine, SegmentMeta};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::DEFAULT_DELETE_RATIO_THRESHOLD;
use nodedb_columnar::delete_bitmap::DeleteBitmap;
use nodedb_columnar::versions::SegmentVersions;
use nodedb_types::columnar::ColumnarSchema;

/// One segment a compaction pass rewrites, captured under the lock.
struct CompactionPlan {
    meta: SegmentMeta,
    deletes: DeleteBitmap,
    versions: SegmentVersions,
}

/// What one maintenance pass did to a collection.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceOutcome {
    /// Whether the memtable reached its threshold and flushed to a segment.
    pub flushed: bool,
    /// Row versions the purge removed.
    pub purged: u64,
    /// Segments the compaction rewrote or removed.
    pub compacted: u64,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// One maintenance pass over `collection`: flush the memtable when it is
    /// due, purge history below the collection's horizon, compact segments
    /// the purge thinned, and persist the state when it changed.
    ///
    /// A collection that is not bitemporal purges at the current ordinal. A
    /// bitemporal one keeps its whole history.
    pub async fn maintain(&self, collection: &str) -> Result<MaintenanceOutcome, LiteError> {
        let flushed = self.flush_if_due(collection).await?;
        let purged = self.purge_at_horizon(collection)?;
        let compacted = self.compact_purged(collection).await?;
        self.persist_state(collection).await?;
        Ok(MaintenanceOutcome {
            flushed,
            purged,
            compacted,
        })
    }

    /// Purge history below the collection's horizon, then compact every
    /// segment the purge thinned past the delete-ratio threshold. Returns
    /// whether a segment was rewritten.
    pub async fn try_compact_collection(&self, collection: &str) -> Result<bool, LiteError> {
        self.purge_at_horizon(collection)?;
        let compacted = self.compact_purged(collection).await?;
        self.persist_state(collection).await?;
        Ok(compacted > 0)
    }

    /// Remove every row version that ended at or below the ordinal
    /// `horizon`, then compact the segments it thinned. The version each key
    /// shows at the horizon stays. Returns the number of versions removed.
    pub async fn purge_versions_below(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        let purged = {
            let state_arc = self.lookup(collection)?;
            let mut s = Self::lock_state(&state_arc)?;
            let purged = s.mutation.purge_versions_below(horizon) as u64;
            if purged > 0 {
                s.dirty = true;
            }
            purged
        };
        self.compact_purged(collection).await?;
        self.persist_state(collection).await?;
        Ok(purged)
    }

    /// The audit retention of a bitemporal collection: purge every version
    /// that ended at or below the ordinal `horizon`. A collection that is
    /// not bitemporal has no audit retention and returns 0.
    pub async fn purge_bitemporal_before(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        let bitemporal = {
            let state_arc = self.lookup(collection)?;
            Self::lock_state(&state_arc)?.bitemporal
        };
        if !bitemporal {
            return Ok(0);
        }
        self.purge_versions_below(collection, horizon).await
    }

    /// Purge at the collection's own horizon. Returns the versions removed.
    fn purge_at_horizon(&self, collection: &str) -> Result<u64, LiteError> {
        let state_arc = self.lookup(collection)?;
        let mut s = Self::lock_state(&state_arc)?;
        let Some(horizon) = s.purge_horizon() else {
            return Ok(0);
        };
        let purged = s.mutation.purge_versions_below(horizon) as u64;
        if purged > 0 {
            s.dirty = true;
        }
        Ok(purged)
    }

    /// Rewrite every segment whose purged rows pass the delete-ratio
    /// threshold. Returns the number of segments rewritten or removed.
    async fn compact_purged(&self, collection: &str) -> Result<u64, LiteError> {
        let state_arc = self.lookup(collection)?;
        let (plans, schema, profile_tag) = {
            let s = Self::lock_state(&state_arc)?;
            let mut plans = Vec::new();
            for meta in &s.segments {
                let segment_id = u64::from(meta.segment_id);
                let purged = s.mutation.purged_rows(segment_id);
                if purged.is_empty()
                    || !purged.should_compact(meta.row_count, DEFAULT_DELETE_RATIO_THRESHOLD)
                {
                    continue;
                }
                plans.push(CompactionPlan {
                    meta: meta.clone(),
                    deletes: s
                        .mutation
                        .delete_bitmap(segment_id)
                        .cloned()
                        .unwrap_or_default(),
                    versions: s
                        .mutation
                        .segment_versions(segment_id)
                        .cloned()
                        .unwrap_or_default(),
                });
            }
            (plans, s.mutation.schema().clone(), s.profile_tag())
        };

        let mut compacted = 0u64;
        for plan in plans {
            if self
                .compact_one(collection, plan, &schema, profile_tag)
                .await?
            {
                compacted += 1;
            }
        }
        Ok(compacted)
    }

    /// Rewrite one planned segment. Returns `false` when a write changed the
    /// segment since the plan: the next pass compacts it.
    async fn compact_one(
        &self,
        collection: &str,
        plan: CompactionPlan,
        schema: &ColumnarSchema,
        profile_tag: u8,
    ) -> Result<bool, LiteError> {
        let state_arc = self.lookup(collection)?;
        let Some(seg_bytes) =
            load_segment_bytes(&*self.storage, collection, plan.meta.blob_id).await?
        else {
            return Ok(false);
        };
        let result = nodedb_columnar::compaction::compact_segment(
            &seg_bytes,
            &plan.deletes,
            &plan.versions,
            schema,
            profile_tag,
            &self.memory,
            None,
        )
        .map_err(columnar_err_to_lite)?;

        // The new bytes go to a fresh blob before any state names them.
        let new_blob = match &result.segment {
            Some(bytes) => {
                let blob_id = Self::lock_state(&state_arc)?.take_blob_id(collection)?;
                store_segment_bytes(&*self.storage, collection, blob_id, bytes).await?;
                Some(blob_id)
            }
            None => None,
        };

        let installed = {
            let mut s = Self::lock_state(&state_arc)?;
            let segment_id = u64::from(plan.meta.segment_id);
            let unchanged = s
                .segments
                .iter()
                .any(|m| m.segment_id == plan.meta.segment_id && m.blob_id == plan.meta.blob_id)
                && s.mutation
                    .delete_bitmap(segment_id)
                    .map_or(0, DeleteBitmap::deleted_count)
                    == plan.deletes.deleted_count()
                && s.mutation.segment_versions(segment_id) == Some(&plan.versions);
            if unchanged {
                s.mutation.install_compacted_segment(
                    segment_id,
                    &result.row_map,
                    result.versions,
                    result.ended,
                );
                match new_blob {
                    Some(blob_id) => {
                        if let Some(meta) = s
                            .segments
                            .iter_mut()
                            .find(|m| m.segment_id == plan.meta.segment_id)
                        {
                            meta.blob_id = blob_id;
                            meta.row_count = result.live_rows as u64;
                        }
                    }
                    None => s.segments.retain(|m| m.segment_id != plan.meta.segment_id),
                }
                s.dirty = true;
            }
            unchanged
        };

        if !installed {
            if let Some(blob_id) = new_blob {
                remove_segment_bytes(&*self.storage, collection, blob_id).await?;
            }
            return Ok(false);
        }

        // One batch names the new blob. The old bytes leave after it.
        self.persist_state(collection).await?;
        remove_segment_bytes(&*self.storage, collection, plan.meta.blob_id).await?;
        Ok(true)
    }
}
