// SPDX-License-Identifier: Apache-2.0
//! Private version purge and segment compaction with durable publication.

use super::prepared::PreparedColumnarMutation;
use super::segments::{
    columnar_err_to_lite, load_segment_bytes, remove_segment_bytes, store_segment_bytes,
};
use super::state::{CollectionState, ColumnarEngine, SegmentMeta};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::pk_index::RowLocation;
use nodedb_columnar::{DEFAULT_DELETE_RATIO_THRESHOLD, DeleteBitmap, SegmentVersions};
use nodedb_types::value::Value;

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
        self.maintain_admitted(collection, None).await
    }

    /// [`Self::maintain`] whose commits run under `permit`, when one is given.
    pub(crate) async fn maintain_admitted(
        &self,
        collection: &str,
        permit: Option<&TextMutationPermit>,
    ) -> Result<MaintenanceOutcome, LiteError> {
        let flushed = self.flush_if_due_admitted(collection, permit).await?;
        let (purged, compacted) = self.purge_and_compact(collection, None, permit).await?;
        Ok(MaintenanceOutcome {
            flushed,
            purged,
            compacted,
        })
    }

    /// Purge expired history and compact retained segments.
    pub async fn try_compact_collection(&self, collection: &str) -> Result<bool, LiteError> {
        Ok(self.purge_and_compact(collection, None, None).await?.1 > 0)
    }

    /// Remove history that ends at or below `horizon`, retaining its visible version.
    /// An open snapshot pin lowers `horizon` to the store's snapshot horizon.
    pub async fn purge_versions_below(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        Ok(self
            .purge_and_compact(collection, Some(horizon), None)
            .await?
            .0)
    }

    /// Apply audit retention only to collections with bitemporal tracking.
    pub async fn purge_bitemporal_before(
        &self,
        collection: &str,
        horizon: i64,
    ) -> Result<u64, LiteError> {
        self.purge_bitemporal_before_admitted(collection, horizon, None)
            .await
    }

    /// [`Self::purge_bitemporal_before`] that commits under `permit`, when one is given.
    pub(crate) async fn purge_bitemporal_before_admitted(
        &self,
        collection: &str,
        horizon: i64,
        permit: Option<&TextMutationPermit>,
    ) -> Result<u64, LiteError> {
        let bitemporal = {
            let state = self.lookup(collection)?;
            Self::lock_state(&state)?.bitemporal
        };
        if !bitemporal {
            return Ok(0);
        }
        Ok(self
            .purge_and_compact(collection, Some(horizon), permit)
            .await?
            .0)
    }

    async fn purge_and_compact(
        &self,
        collection: &str,
        horizon: Option<i64>,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(u64, u64), LiteError> {
        let mut prepared = self.prepare_mutation_admitted(collection, permit).await?;
        // An open snapshot pin holds every purge, a requested audit cutoff included.
        let snapshot_horizon = self.commits.snapshots.horizon();
        let horizon = match horizon {
            Some(cutoff) => Some(cutoff.min(snapshot_horizon)),
            None => prepared.candidate.purge_horizon(snapshot_horizon),
        };
        let purged = horizon.map_or(0, |horizon| {
            prepared.candidate.mutation.purge_versions_below(horizon) as u64
        });
        let retired = self.compact_candidate(collection, &mut prepared).await?;
        let compacted = retired.len() as u64;
        if purged > 0 || !retired.is_empty() {
            prepared.set_structural_bump(crate::storage::snapshot::StructuralEpochBump::new(
                &self.commits.snapshots,
                collection,
            ));
        }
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
            self.rewrite_segment(collection, state, &meta, &deletes, &versions)
                .await?;
            retired.push(meta.blob_id);
        }
        Ok(retired)
    }

    /// Erase every stored version of key `pk` of `collection`, history
    /// included: each segment that holds one is rewritten without it.
    ///
    /// The memtable flushes first, so every version sits in a segment.
    /// Delete the live row first. Returns the rows erased. Both commits run
    /// under `permit`.
    pub(crate) async fn erase_key(
        &self,
        collection: &str,
        pk: &Value,
        permit: &TextMutationPermit,
    ) -> Result<u64, LiteError> {
        self.flush_collection_admitted(collection, Some(permit))
            .await?;
        let mut prepared = self
            .prepare_mutation_admitted(collection, Some(permit))
            .await?;
        let state = &mut prepared.candidate;
        // A composite key is a `Value::Array` of every key column.
        let pk_bytes = state
            .mutation
            .encode_key(pk)
            .map_err(columnar_err_to_lite)?;
        let mut rows: Vec<RowLocation> = state.mutation.version_chains().get(&pk_bytes).to_vec();
        rows.extend(state.mutation.closed_location(&pk_bytes));
        rows.extend(state.mutation.pk_index().get(&pk_bytes).copied());
        if rows.is_empty() {
            return Ok(0);
        }
        let mut retired = Vec::new();
        let mut erased = 0u64;
        for meta in state.segments.clone() {
            let segment_id = u64::from(meta.segment_id);
            let mut doomed: Vec<u32> = rows
                .iter()
                .filter(|location| location.segment_id == segment_id)
                .map(|location| location.row_index)
                .collect();
            doomed.sort_unstable();
            doomed.dedup();
            if doomed.is_empty() {
                continue;
            }
            let mut deletes = state
                .mutation
                .delete_bitmap(segment_id)
                .cloned()
                .unwrap_or_default();
            let mut versions = state
                .mutation
                .segment_versions(segment_id)
                .cloned()
                .unwrap_or_default();
            // A deleted row with no end is a purged row, which compaction drops.
            for &row in &doomed {
                deletes.mark_deleted(row);
                versions.reopen(row);
            }
            self.rewrite_segment(collection, state, &meta, &deletes, &versions)
                .await?;
            retired.push(meta.blob_id);
            erased = erased.saturating_add(u64::try_from(doomed.len()).unwrap_or(u64::MAX));
        }
        state.dirty = true;
        if erased > 0 {
            prepared.set_structural_bump(crate::storage::snapshot::StructuralEpochBump::new(
                &self.commits.snapshots,
                collection,
            ));
        }
        let _retirement_lease = prepared.retain_lease();
        self.commit_prepared(collection, prepared, &[]).await?;
        for blob_id in retired {
            remove_segment_bytes(self.storage.as_ref(), collection, blob_id).await?;
        }
        Ok(erased)
    }

    /// Rewrite segment `meta` of `state` without the rows `deletes` and
    /// `versions` mark purged, and install the result. The caller retires
    /// the old blob once the candidate commits.
    async fn rewrite_segment(
        &self,
        collection: &str,
        state: &mut CollectionState,
        meta: &SegmentMeta,
        deletes: &DeleteBitmap,
        versions: &SegmentVersions,
    ) -> Result<(), LiteError> {
        let segment_id = u64::from(meta.segment_id);
        {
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
                meta,
                &reader,
                state.profile_tag(),
            )?;
            let result = nodedb_columnar::compaction::compact_segment(
                &bytes,
                deletes,
                versions,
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
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::Value;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

    use super::super::segment_test_storage::SegmentFaultStorage;
    use super::super::state::ColumnarEngine;
    use crate::query::engine::{test_governor, test_scoped_memory};
    use crate::storage::publish_hook::CommitId;

    /// A row in stored order: `_ts_system`, `_ts_valid_from`, `_ts_valid_until`, `id`, `amount`.
    fn row(stamp: i64, amount: i64) -> Vec<Value> {
        vec![
            Value::Integer(stamp),
            Value::Integer(25),
            Value::Integer(50),
            Value::Integer(1),
            Value::Integer(amount),
        ]
    }

    /// An open pin lowers an audit cutoff to the snapshot horizon. The cutoff holds once the pin drops.
    #[tokio::test]
    async fn an_open_pin_clamps_the_audit_purge() {
        let storage = Arc::new(SegmentFaultStorage::open().await);
        let governor = test_governor();
        let engine = ColumnarEngine::new(
            Arc::clone(&storage),
            test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        );
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("amount", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .create_collection("c", schema, ColumnarProfile::Plain, true)
            .await
            .expect("collection");

        let snapshots = Arc::clone(&engine.commits.snapshots);
        let base = snapshots.horizon();
        engine
            .insert("c", &row(base - 1_000, 3), base - 1_000)
            .await
            .expect("row");
        engine.flush_collection("c").await.expect("flush");
        let pin = snapshots.capture(CommitId::new(1));
        assert_eq!(pin.cut.ordinal, base);
        engine
            .delete("c", &Value::Integer(1), base + 100)
            .await
            .expect("delete");
        snapshots.publish_ordinal(base + 100);

        let held = engine
            .purge_bitemporal_before("c", i64::MAX)
            .await
            .expect("purge");
        assert_eq!(held, 0, "the pin reads the version the delete ended");

        drop(pin);
        let purged = engine
            .purge_bitemporal_before("c", i64::MAX)
            .await
            .expect("purge");
        assert_eq!(purged, 1);
    }
}
