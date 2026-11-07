// SPDX-License-Identifier: Apache-2.0

//! Whole-collection `TRUNCATE` on the Lite columnar engine.
//!
//! The collection stays registered with its schema, profile, and bitemporal
//! flag. Segment ids keep counting from where they were, so a stale reader
//! can never name a new segment by an old id.
//!
//! A bitemporal collection closes every current key at the truncate's
//! ordinal and keeps its history, as Origin does. `erase_history` removes
//! every row and version even there.

use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::store::{ColumnarEngine, SegmentMeta, remove_segment_bytes};

/// How a `TRUNCATE` treats a collection's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TruncateMode {
    /// The system-time ordinal a bitemporal truncate closes each key at.
    pub stamp: i64,
    /// Remove every row and version even on a bitemporal collection.
    pub erase_history: bool,
}

impl TruncateMode {
    /// A plain `TRUNCATE` at a fresh ordinal: a bitemporal collection keeps
    /// its history.
    pub fn at_now() -> Self {
        Self {
            stamp: crate::runtime::next_system_ordinal(),
            erase_history: false,
        }
    }
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Truncate `collection`. Returns the number of current rows that
    /// existed.
    ///
    /// A bitemporal collection without `erase_history` ends every current
    /// row at `mode.stamp`. Its history stays readable `AS OF` a cut before
    /// the truncate. Any other truncate removes the memtable, the primary-key
    /// index, every delete bitmap, every version, and every flushed segment.
    ///
    /// Errors when `collection` is not a columnar collection.
    pub async fn truncate(&self, collection: &str, mode: TruncateMode) -> Result<usize, LiteError> {
        let state_arc = self.lookup(collection)?;
        let keeps_history = Self::lock_state(&state_arc)?.is_bitemporal() && !mode.erase_history;
        if keeps_history {
            return self.close_every_key(collection, mode.stamp).await;
        }

        // Drain in-memory state under the lock, then do storage I/O with the
        // lock dropped.
        let (segments, truncated): (Vec<SegmentMeta>, usize) = {
            let mut s = Self::lock_state(&state_arc)?;
            let truncated = s.mutation.live_row_count();
            // Lite runs no transaction undo log, so the pre-image is dropped.
            drop(s.mutation.truncate());
            s.memtable_changed();
            (std::mem::take(&mut s.segments), truncated)
        };

        // The empty state lands first, so a crash never leaves a segment
        // list naming removed bytes.
        self.persist_state_now(collection).await?;
        for seg in &segments {
            remove_segment_bytes(&*self.storage, collection, seg.blob_id).await?;
        }

        Ok(truncated)
    }

    /// End every current row of `collection` at `stamp`, keeping history.
    async fn close_every_key(&self, collection: &str, stamp: i64) -> Result<usize, LiteError> {
        let pk_idx = self
            .schema(collection)
            .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?
            .columns
            .iter()
            .position(|c| c.primary_key)
            .unwrap_or(0);
        let pks: Vec<Value> = self
            .list_rows(collection)
            .await?
            .into_iter()
            .map(|row| row.get(pk_idx).cloned().unwrap_or(Value::Null))
            .collect();
        let mut closed = 0usize;
        for pk in &pks {
            if self.delete(collection, pk, stamp)? {
                closed += 1;
            }
        }
        self.persist_state(collection).await?;
        Ok(closed)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::value::Value;

    use super::*;
    use crate::PagedbStorageMem;
    use crate::query::engine::{test_governor, test_scoped_memory};

    async fn engine(bitemporal: bool) -> ColumnarEngine<PagedbStorageMem> {
        let storage = Arc::new(
            PagedbStorageMem::open_in_memory()
                .await
                .expect("in-memory pagedb"),
        );
        let governor = test_governor();
        let engine = ColumnarEngine::new(
            storage,
            test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        );
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .create_collection("t", schema, ColumnarProfile::Plain, bitemporal)
            .await
            .expect("create");
        engine
    }

    fn row(i: i64) -> Vec<Value> {
        vec![Value::Integer(i), Value::Integer(i * 10)]
    }

    fn mode(stamp: i64, erase_history: bool) -> TruncateMode {
        TruncateMode {
            stamp,
            erase_history,
        }
    }

    #[tokio::test]
    async fn truncate_empties_memtable_and_keeps_schema() {
        let engine = engine(false).await;
        for i in 1..=3 {
            engine.insert("t", &row(i), 10).expect("insert");
        }
        assert_eq!(
            engine
                .truncate("t", mode(20, false))
                .await
                .expect("truncate"),
            3
        );
        assert_eq!(engine.row_count("t"), 0);
        assert!(engine.list_rows("t").await.expect("rows").is_empty());
        assert!(engine.schema("t").is_some(), "schema survives");
        engine
            .insert("t", &row(1), 30)
            .expect("insert after truncate");
        assert_eq!(engine.row_count("t"), 1);
    }

    #[tokio::test]
    async fn truncate_drops_flushed_segments() {
        let engine = engine(false).await;
        for i in 1..=3 {
            engine.insert("t", &row(i), 10).expect("insert");
        }
        engine.flush_collection("t").await.expect("flush");
        engine.insert("t", &row(4), 20).expect("insert");
        assert_eq!(
            engine
                .truncate("t", mode(30, false))
                .await
                .expect("truncate"),
            4
        );
        assert!(
            engine
                .read_segments("t")
                .await
                .expect("segments")
                .is_empty()
        );
        assert!(engine.list_rows("t").await.expect("rows").is_empty());
    }

    /// A bitemporal truncate closes every key and keeps history. With
    /// `erase_history` it removes every version.
    #[tokio::test]
    async fn bitemporal_truncate_keeps_history_unless_erased() {
        use nodedb_columnar::VersionCut;

        let engine = engine(true).await;
        engine.insert("t", &row(1), 10).expect("insert");
        engine.insert("t", &row(2), 11).expect("insert");
        assert_eq!(
            engine
                .truncate("t", mode(20, false))
                .await
                .expect("truncate"),
            2
        );
        assert!(engine.list_rows("t").await.expect("rows").is_empty());
        let before = engine
            .scan_versions("t", VersionCut::At(15))
            .await
            .expect("as of");
        assert_eq!(before.len(), 2, "history before the truncate stays");

        engine
            .truncate("t", mode(30, true))
            .await
            .expect("erase history");
        assert!(
            engine
                .scan_versions("t", VersionCut::All)
                .await
                .expect("all versions")
                .is_empty()
        );
    }

    #[tokio::test]
    async fn truncate_unknown_collection_is_an_error() {
        let engine = engine(false).await;
        assert!(engine.truncate("nope", mode(1, false)).await.is_err());
    }
}
