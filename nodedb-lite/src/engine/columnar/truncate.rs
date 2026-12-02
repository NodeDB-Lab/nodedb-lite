// SPDX-License-Identifier: Apache-2.0

//! Whole-collection `TRUNCATE` on the Lite columnar engine.
//!
//! The collection stays registered with its schema, profile, and bitemporal
//! flag. Segment ids keep counting from where they were, so a stale reader
//! can never name a new segment by an old id.
//!
//! A bitemporal collection closes every current key at the truncate's
//! ordinal and keeps its history, as Origin does. [`TruncateEnd::Erase`]
//! removes every row and version even there.

use crate::engine::fts::ordinal_admission::OrdinalAdmission;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::store::{ColumnarEngine, PreparedColumnarMutation, key_of_row, remove_segment_bytes};

/// How a `TRUNCATE` treats a collection's history, as a plan names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruncateMode {
    /// A plain `TRUNCATE`. A bitemporal collection keeps its history and
    /// closes each current key at an ordinal the truncate draws under its
    /// write admission.
    Now,
    /// A bitemporal collection keeps its history and closes each current
    /// key at this system-time ordinal.
    At(i64),
    /// Remove every row and version even on a bitemporal collection.
    EraseHistory,
}

/// A resolved `TRUNCATE`, as the columnar engine applies it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TruncateEnd {
    /// A bitemporal collection closes each current key at this ordinal and
    /// keeps its history. Any other collection removes every row.
    CloseAt(i64),
    /// Remove every row and version even on a bitemporal collection.
    Erase,
}

impl TruncateMode {
    /// Resolve the mode under write admission. [`TruncateMode::Now`] draws
    /// its ordinal here.
    pub(crate) fn resolve(self, admission: OrdinalAdmission<'_>) -> TruncateEnd {
        match self {
            Self::Now => TruncateEnd::CloseAt(crate::runtime::next_system_ordinal(admission)),
            Self::At(stamp) => TruncateEnd::CloseAt(stamp),
            Self::EraseHistory => TruncateEnd::Erase,
        }
    }
}

impl TruncateEnd {
    /// The ordinal a bitemporal collection closes its current keys at.
    /// `None` when the truncate erases history.
    pub(crate) fn close_stamp(self) -> Option<i64> {
        match self {
            Self::CloseAt(stamp) => Some(stamp),
            Self::Erase => None,
        }
    }
}

/// What the truncates of one candidate did to its collection's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum CandidateTruncate {
    /// No truncate erased history. A bitemporal collection closed its
    /// current rows, and any other collection keeps no history.
    Closed,
    /// A truncate erased the history of a bitemporal collection.
    Erased,
}

/// Record a truncate with `end` on `prepared`.
///
/// An erase on a bitemporal collection marks the candidate `Erased`, and a
/// later close keeps the mark: the earlier versions are gone either way.
/// An erase on a collection without history closes it, so the sync entry
/// asks Origin for no erase.
fn record_truncate(prepared: &mut PreparedColumnarMutation, end: TruncateEnd) {
    let erased = prepared.truncated == Some(CandidateTruncate::Erased)
        || (end == TruncateEnd::Erase && prepared.candidate.is_bitemporal());
    prepared.truncated = Some(if erased {
        CandidateTruncate::Erased
    } else {
        CandidateTruncate::Closed
    });
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Truncate `collection`. Returns the number of current rows that
    /// existed.
    ///
    /// A bitemporal collection under [`TruncateEnd::CloseAt`] ends every
    /// current row at its ordinal. Its history stays readable `AS OF` a cut before
    /// the truncate. Any other truncate removes the memtable, the primary-key
    /// index, every delete bitmap, every version, and every flushed segment.
    ///
    /// The truncate queues one columnar sync entry in its batch when the
    /// columnar queue is attached. The entry asks Origin to erase history
    /// for [`TruncateEnd::Erase`] on a bitemporal collection.
    ///
    /// Errors when `collection` is not a columnar collection.
    pub async fn truncate(&self, collection: &str, end: TruncateEnd) -> Result<usize, LiteError> {
        let (prepared, truncated, retired) = self.prepare_truncate(collection, end).await?;
        let _retirement_lease = prepared.retain_lease();
        self.commit_prepared(collection, prepared, &[]).await?;
        self.retire_truncated_segments(collection, &retired).await?;
        Ok(truncated)
    }

    pub(crate) async fn retire_truncated_segments(
        &self,
        collection: &str,
        retired: &[u32],
    ) -> Result<(), LiteError> {
        for &blob_id in retired {
            remove_segment_bytes(self.storage.as_ref(), collection, blob_id).await?;
        }
        Ok(())
    }

    /// Truncate the candidate `prepared` of `collection` in place, with every
    /// row it already staged. Returns the flushed segments the clear retired.
    ///
    /// A transaction block calls it on its own candidate. The candidate's
    /// derived effects drop, since the block's COMMIT clears every overlay
    /// of the collection before the candidate's later effects publish. The
    /// candidate records the truncate, so its COMMIT queues a truncate entry
    /// before the entries of its later rows.
    pub(crate) async fn truncate_candidate(
        &self,
        collection: &str,
        prepared: &mut PreparedColumnarMutation,
        end: TruncateEnd,
    ) -> Result<Vec<u32>, LiteError> {
        let close = end
            .close_stamp()
            .filter(|_| prepared.candidate.is_bitemporal());
        let segments = if let Some(stamp) = close {
            let columns = prepared.candidate.mutation.schema().columns.clone();
            let rows = prepared
                .current_rows(self.storage.as_ref(), collection)
                .await?;
            for row in rows {
                // A composite key closes by every key column.
                let pk = key_of_row(&columns, &row);
                prepared
                    .candidate
                    .mutation
                    .delete(&pk, stamp)
                    .map_err(|error| LiteError::BadRequest {
                        detail: error.to_string(),
                    })?;
            }
            Vec::new()
        } else {
            drop(prepared.candidate.mutation.truncate());
            std::mem::take(&mut prepared.candidate.segments)
        };
        prepared.candidate.memtable_changed();
        prepared.discard_effects();
        record_truncate(prepared, end);
        Ok(segments
            .into_iter()
            .map(|segment| segment.blob_id)
            .collect())
    }

    pub(crate) async fn prepare_truncate(
        &self,
        collection: &str,
        end: TruncateEnd,
    ) -> Result<(PreparedColumnarMutation, usize, Vec<u32>), LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let truncated = prepared.candidate.mutation.live_row_count();
        let close = end
            .close_stamp()
            .filter(|_| prepared.candidate.is_bitemporal());
        let segments = if let Some(stamp) = close {
            let columns = prepared.candidate.mutation.schema().columns.clone();
            let rows = self.list_rows(collection).await?;
            for row in rows {
                // A composite key closes by every key column.
                let pk = key_of_row(&columns, &row);
                prepared
                    .candidate
                    .mutation
                    .delete(&pk, stamp)
                    .map_err(|error| LiteError::BadRequest {
                        detail: error.to_string(),
                    })?;
            }
            Vec::new()
        } else {
            drop(prepared.candidate.mutation.truncate());
            std::mem::take(&mut prepared.candidate.segments)
        };
        prepared.candidate.memtable_changed();
        record_truncate(&mut prepared, end);
        Ok((
            prepared,
            truncated,
            segments
                .into_iter()
                .map(|segment| segment.blob_id)
                .collect(),
        ))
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

    /// A row for a bitemporal collection: null audit cells, then `id` and `v`.
    fn audited_row(i: i64) -> Vec<Value> {
        vec![
            Value::Null,
            Value::Null,
            Value::Null,
            Value::Integer(i),
            Value::Integer(i * 10),
        ]
    }

    fn mode(stamp: i64, erase_history: bool) -> TruncateEnd {
        if erase_history {
            TruncateEnd::Erase
        } else {
            TruncateEnd::CloseAt(stamp)
        }
    }

    #[tokio::test]
    async fn truncate_empties_memtable_and_keeps_schema() {
        let engine = engine(false).await;
        for i in 1..=3 {
            engine.insert("t", &row(i), 10).await.expect("insert");
        }
        assert_eq!(
            engine
                .truncate("t", mode(20, false))
                .await
                .expect("truncate"),
            3
        );
        assert_eq!(engine.row_count("t").expect("row count"), 0);
        assert!(engine.list_rows("t").await.expect("rows").is_empty());
        assert!(
            engine.schema("t").expect("columnar metadata").is_some(),
            "schema survives"
        );
        engine
            .insert("t", &row(1), 30)
            .await
            .expect("insert after truncate");
        assert_eq!(engine.row_count("t").expect("row count"), 1);
    }

    #[tokio::test]
    async fn truncate_drops_flushed_segments() {
        let engine = engine(false).await;
        for i in 1..=3 {
            engine.insert("t", &row(i), 10).await.expect("insert");
        }
        engine.flush_collection("t").await.expect("flush");
        engine.insert("t", &row(4), 20).await.expect("insert");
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
        engine
            .insert("t", &audited_row(1), 10)
            .await
            .expect("insert");
        engine
            .insert("t", &audited_row(2), 11)
            .await
            .expect("insert");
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
