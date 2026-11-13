// SPDX-License-Identifier: Apache-2.0
//! Private version purge and segment compaction with durable publication.

use super::prepared::PreparedColumnarMutation;
use super::segments::{
    columnar_err_to_lite, load_segment_bytes, remove_segment_bytes, store_segment_bytes,
};
use super::state::ColumnarEngine;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::DEFAULT_DELETE_RATIO_THRESHOLD;

/// Changes committed by one collection maintenance pass.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MaintenanceOutcome {
    pub flushed: bool,
    pub purged: u64,
    pub compacted: u64,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Flush due rows, purge expired versions, and compact the retained segments.
    pub async fn maintain(&self, collection: &str) -> Result<MaintenanceOutcome, LiteError> {
        let flushed = self.flush_if_due(collection).await?;
        let (purged, compacted) = self.purge_and_compact(collection, None).await?;
        Ok(MaintenanceOutcome {
            flushed,
            purged,
            compacted,
        })
    }

    /// Purge expired history and compact retained segments.
    pub async fn try_compact_collection(&self, collection: &str) -> Result<bool, LiteError> {
        Ok(self.purge_and_compact(collection, None).await?.1 > 0)
    }

    /// Remove history that ends at or below `horizon`, retaining its visible version.
    pub async fn purge_versions_below(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        Ok(self.purge_and_compact(collection, Some(horizon)).await?.0)
    }

    /// Apply audit retention only to collections with bitemporal tracking.
    pub async fn purge_bitemporal_before(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        let bitemporal = {
            let state = self.lookup(collection)?;
            Self::lock_state(&state)?.bitemporal
        };
        if !bitemporal {
            return Ok(0);
        }
        self.purge_versions_below(collection, horizon).await
    }

    async fn purge_and_compact(
        &self,
        collection: &str,
        horizon: Option<i64>,
    ) -> Result<(u64, u64), LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let horizon = horizon.or_else(|| prepared.candidate.purge_horizon());
        let purged = horizon.map_or(0, |horizon| {
            prepared.candidate.mutation.purge_versions_below(horizon) as u64
        });
        let retired = self.compact_candidate(collection, &mut prepared).await?;
        let compacted = retired.len() as u64;
        let _retirement_lease = prepared.retain_lease();
        self.commit_prepared(collection, prepared, &[]).await?;
        for blob_id in retired {
            remove_segment_bytes(self.storage.as_ref(), collection, blob_id).await?;
        }
        Ok((purged, compacted))
    }

    async fn compact_candidate(
        &self,
        collection: &str,
        prepared: &mut PreparedColumnarMutation,
    ) -> Result<Vec<u32>, LiteError> {
        let state = &mut prepared.candidate;
        let mut retired = Vec::new();
        for meta in state.segments.clone() {
            let segment_id = u64::from(meta.segment_id);
            let purged = state.mutation.purged_rows(segment_id);
            if purged.is_empty()
                || !purged.should_compact(meta.row_count, DEFAULT_DELETE_RATIO_THRESHOLD)
            {
                continue;
            }
            let deletes = state
                .mutation
                .delete_bitmap(segment_id)
                .cloned()
                .unwrap_or_default();
            let versions = state
                .mutation
                .segment_versions(segment_id)
                .cloned()
                .unwrap_or_default();
            let bytes = load_segment_bytes(self.storage.as_ref(), collection, meta.blob_id)
                .await?
                .ok_or_else(|| LiteError::Storage {
                    detail: format!(
                        "columnar collection '{collection}' segment {} is missing",
                        meta.segment_id
                    ),
                })?;
            let reader = nodedb_columnar::reader::SegmentReader::open(&bytes)
                .map_err(columnar_err_to_lite)?;
            super::schema_witness::check_segment_witness(
                collection,
                &meta,
                &reader,
                state.profile_tag(),
            )?;
            let result = nodedb_columnar::compaction::compact_segment(
                &bytes,
                &deletes,
                &versions,
                &meta.written_schema,
                state.profile_tag(),
                &self.memory,
                None,
            )
            .map_err(columnar_err_to_lite)?;
            let new_blob = if let Some(bytes) = &result.segment {
                let blob_id = state.take_blob_id(collection)?;
                store_segment_bytes(self.storage.as_ref(), collection, blob_id, bytes).await?;
                Some(blob_id)
            } else {
                None
            };
            state.mutation.install_compacted_segment(
                segment_id,
                &result.row_map,
                result.versions,
                result.ended,
            );
            match new_blob {
                Some(blob_id) => {
                    for current in &mut state.segments {
                        if current.segment_id == meta.segment_id {
                            current.blob_id = blob_id;
                            current.written_schema = meta.written_schema.clone();
                            current.row_count = result.live_rows as u64;
                        }
                    }
                }
                None => state
                    .segments
                    .retain(|current| current.segment_id != meta.segment_id),
            }
            retired.push(meta.blob_id);
        }
        Ok(retired)
    }
}
