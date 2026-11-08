// SPDX-License-Identifier: Apache-2.0

//! Columnar row scans at a version cut, segment reads, and collection counts.
//!
//! Every scan selects rows through the shared visibility rules of
//! `nodedb_columnar`: a read at a cut sees exactly the versions
//! `MutationEngine::row_visible` admits.

use super::decode::decoded_column_value;
use super::segments::load_segment_bytes;
use super::state::{ColumnarEngine, SegmentMeta};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::VersionCut;
use nodedb_columnar::delete_bitmap::DeleteBitmap;
use nodedb_columnar::pk_index::RowLocation;
use nodedb_types::value::Value;

/// How many times a scan restarts when a compaction rewrites a segment it
/// planned to read.
const SCAN_ATTEMPTS: usize = 4;

/// One stored row version a scan returns.
#[derive(Debug, Clone, PartialEq)]
pub struct VersionedRow {
    /// The system-time ordinal the version starts at.
    pub sys_from: i64,
    /// The row's values in schema column order.
    pub values: Vec<Value>,
}

/// The rows of one flushed segment a scan reads, planned under the lock.
struct SegmentPlan {
    meta: SegmentMeta,
    /// `(row index, sys_from)` of every row the cut sees.
    rows: Vec<(u32, i64)>,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Scan the current rows of a columnar collection, in schema column order.
    ///
    /// Reads memtable rows first, then flushed segments. A row a write
    /// ended is not returned.
    pub async fn list_rows(&self, collection: &str) -> Result<Vec<Vec<Value>>, LiteError> {
        Ok(self
            .scan_versions(collection, VersionCut::Current)
            .await?
            .into_iter()
            .map(|row| row.values)
            .collect())
    }

    /// Scan the row versions of a collection a read at `cut` sees.
    ///
    /// `Current` returns the newest version of each key. `At(ordinal)`
    /// returns the version of each key visible at that ordinal. `All`
    /// returns every retained version. Rows come memtable first, then each
    /// flushed segment in order.
    pub async fn scan_versions(
        &self,
        collection: &str,
        cut: VersionCut,
    ) -> Result<Vec<VersionedRow>, LiteError> {
        for _ in 0..SCAN_ATTEMPTS {
            if let Some(rows) = self.scan_once(collection, cut).await? {
                self.commits.check_readable()?;
                return Ok(rows);
            }
        }
        Err(LiteError::Storage {
            detail: format!(
                "columnar scan of '{collection}': a compaction rewrote a planned segment \
                 {SCAN_ATTEMPTS} times; retry the read"
            ),
        })
    }

    /// One scan attempt. `None` when a segment changed between the plan and
    /// the read.
    async fn scan_once(
        &self,
        collection: &str,
        cut: VersionCut,
    ) -> Result<Option<Vec<VersionedRow>>, LiteError> {
        let state_arc = self.lookup(collection)?;

        // Plan under the inner lock (briefly): visible memtable rows are
        // decoded here, segment rows are only selected.
        let (mut out, plans, col_count) = {
            let s = Self::lock_state(&state_arc)?;
            let engine = &s.mutation;
            let memtable_segment = engine.memtable_segment_id();
            let mut out: Vec<VersionedRow> = Vec::new();
            for row in engine.scan_memtable_versions(cut) {
                let (row_index, _, values) = row.map_err(|e| LiteError::Storage {
                    detail: format!("read memtable row of '{collection}': {e}"),
                })?;
                let sys_from = engine
                    .sys_from_at(RowLocation {
                        segment_id: memtable_segment,
                        row_index,
                    })
                    .unwrap_or(i64::MIN);
                out.push(VersionedRow { sys_from, values });
            }

            let mut plans: Vec<SegmentPlan> = Vec::new();
            for meta in &s.segments {
                let segment_id = u64::from(meta.segment_id);
                if engine.segment_skippable(segment_id, cut) {
                    continue;
                }
                let rows: Vec<(u32, i64)> = (0..meta.row_count)
                    .filter_map(|row| u32::try_from(row).ok())
                    .filter(|&row| engine.row_visible(segment_id, row, cut))
                    .map(|row_index| {
                        let sys_from = engine
                            .sys_from_at(RowLocation {
                                segment_id,
                                row_index,
                            })
                            .unwrap_or(i64::MIN);
                        (row_index, sys_from)
                    })
                    .collect();
                if !rows.is_empty() {
                    plans.push(SegmentPlan {
                        meta: meta.clone(),
                        rows,
                    });
                }
            }
            (out, plans, engine.schema().columns.len())
        };

        // Read each planned segment from storage (lock dropped).
        for plan in plans {
            let seg_id = plan.meta.segment_id;
            let Some(seg_bytes) =
                load_segment_bytes(&*self.storage, collection, plan.meta.blob_id).await?
            else {
                return Ok(None);
            };
            let reader = nodedb_columnar::reader::SegmentReader::open(&seg_bytes).map_err(|e| {
                LiteError::Storage {
                    detail: format!("open segment {seg_id} of '{collection}': {e}"),
                }
            })?;
            // A compaction always drops rows, so a changed row count names
            // a segment rewritten since the plan.
            if reader.row_count() != plan.meta.row_count {
                return Ok(None);
            }

            // A column added after the segment was written reads as NULL.
            let mut decoded: Vec<Option<nodedb_columnar::reader::DecodedColumn>> =
                Vec::with_capacity(col_count);
            for col_idx in 0..col_count {
                if col_idx >= reader.column_count() {
                    decoded.push(None);
                    continue;
                }
                let col = reader
                    .read_column(col_idx)
                    .map_err(|e| LiteError::Storage {
                        detail: format!(
                            "read column {col_idx} of segment {seg_id} of '{collection}': {e}"
                        ),
                    })?;
                decoded.push(Some(col));
            }

            for (row_index, sys_from) in plan.rows {
                let row_idx = row_index as usize;
                let values: Vec<Value> = decoded
                    .iter()
                    .map(|col| {
                        col.as_ref()
                            .map_or(Value::Null, |col| decoded_column_value(col, row_idx))
                    })
                    .collect();
                out.push(VersionedRow { sys_from, values });
            }
        }

        Ok(Some(out))
    }

    /// Read all segment bytes for a collection, as `(segment id, bytes)`.
    pub async fn read_segments(&self, collection: &str) -> Result<Vec<(u32, Vec<u8>)>, LiteError> {
        let state_arc = self.lookup(collection)?;
        let seg_metas: Vec<SegmentMeta> = {
            let s = Self::lock_state(&state_arc)?;
            s.segments.clone()
        };

        let mut segments = Vec::with_capacity(seg_metas.len());
        for seg_meta in &seg_metas {
            if let Some(bytes) =
                load_segment_bytes(&*self.storage, collection, seg_meta.blob_id).await?
            {
                segments.push((seg_meta.segment_id, bytes));
            }
        }

        self.commits.check_readable()?;
        Ok(segments)
    }

    /// Get the delete bitmap for a segment (returns a clone). A marked row
    /// is ended: it is history, or a purge removed it.
    pub fn delete_bitmap(
        &self,
        collection: &str,
        segment_id: u32,
    ) -> Result<Option<DeleteBitmap>, LiteError> {
        self.commits.check_readable()?;
        let collections = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        let Some(state) = collections.get(collection) else {
            return Ok(None);
        };
        let state = Self::lock_state(state)?;
        Ok(state.mutation.delete_bitmap(u64::from(segment_id)).cloned())
    }

    /// Stored rows across all segments + memtable for a collection: current
    /// rows and ended rows kept as history.
    pub fn row_count(&self, collection: &str) -> Result<usize, LiteError> {
        let state = self.lookup(collection)?;
        let state = Self::lock_state(&state)?;
        let segments: u64 = state.segments.iter().map(|meta| meta.row_count).sum();
        Ok(segments as usize + state.mutation.memtable().row_count())
    }

    /// Number of current rows: one per bound primary key.
    pub fn live_row_count(&self, collection: &str) -> Result<usize, LiteError> {
        let state_arc = self.lookup(collection)?;
        let s = Self::lock_state(&state_arc)?;
        Ok(s.mutation.live_row_count())
    }

    /// Whether a collection has bitemporal tracking enabled.
    pub fn is_bitemporal(&self, collection: &str) -> Result<bool, LiteError> {
        self.commits.check_readable()?;
        let collections = self
            .collections
            .read()
            .map_err(|_| LiteError::LockPoisoned)?;
        let Some(state) = collections.get(collection) else {
            return Ok(false);
        };
        let state = Self::lock_state(state)?;
        Ok(state.bitemporal)
    }
}
