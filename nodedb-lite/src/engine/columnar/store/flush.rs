// SPDX-License-Identifier: Apache-2.0

//! Memtable segment writes and collection flushing.

use super::segments::{columnar_err_to_lite, store_segment_bytes};
use super::state::{ColumnarEngine, SegmentMeta};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::writer::SegmentWriter;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Flush the memtable for a collection to a new segment.
    ///
    /// The memtable rows keep their version stamps, delete marks, and chain
    /// entries in the new segment. The segment bytes are written first, then
    /// the engine state and segment list in one batch.
    pub async fn flush_collection(&self, collection: &str) -> Result<(), LiteError> {
        let state_arc = self.lookup(collection)?;

        struct FlushPayload {
            blob_id: u32,
            segment_bytes: Vec<u8>,
        }

        let payload = {
            let mut s = Self::lock_state(&state_arc)?;
            if s.mutation.memtable().is_empty() {
                return Ok(());
            }

            let segment_id =
                u32::try_from(s.mutation.next_segment_id()).map_err(|_| LiteError::Storage {
                    detail: format!("columnar collection '{collection}' ran out of segment ids"),
                })?;

            let profile_tag = s.profile_tag();
            let blob_id = s.take_blob_id(collection)?;
            let (schema, columns, row_count) = s.mutation.memtable_mut().drain_optimized();
            let writer = SegmentWriter::new(profile_tag, self.memory.clone());
            let segment_bytes = writer
                .write_segment(&schema, &columns, row_count, None)
                .map_err(columnar_err_to_lite)?;

            s.mutation
                .on_memtable_flushed(u64::from(segment_id))
                .map_err(|e| LiteError::Storage {
                    detail: format!("on_memtable_flushed: {e}"),
                })?;
            s.segments.push(SegmentMeta {
                segment_id,
                blob_id,
                row_count: row_count as u64,
            });
            s.dirty = true;

            FlushPayload {
                blob_id,
                segment_bytes,
            }
        };

        // Storage I/O with the lock dropped. Large segment bytes go through
        // the segment ext (or KV fallback). The state batch that names the
        // blob runs after the bytes are durable.
        store_segment_bytes(
            &*self.storage,
            collection,
            payload.blob_id,
            &payload.segment_bytes,
        )
        .await?;
        self.persist_state(collection).await?;
        Ok(())
    }

    /// Flush the memtable of `collection` when it reached its flush
    /// threshold. Returns whether a flush ran.
    pub async fn flush_if_due(&self, collection: &str) -> Result<bool, LiteError> {
        let due = {
            let state_arc = self.lookup(collection)?;
            Self::lock_state(&state_arc)?.mutation.should_flush()
        };
        if due {
            self.flush_collection(collection).await?;
        }
        Ok(due)
    }

    /// Flush all collections' memtables.
    pub async fn flush_all(&self) -> Result<(), LiteError> {
        for name in self.collection_names() {
            self.flush_collection(&name).await?;
        }
        Ok(())
    }
}
