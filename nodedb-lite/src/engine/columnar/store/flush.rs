// SPDX-License-Identifier: Apache-2.0
//! Flush private memtables before publishing their durable segment metadata.

use super::segments::{columnar_err_to_lite, store_segment_bytes};
use super::state::{ColumnarEngine, SegmentMeta};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::writer::SegmentWriter;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Commit the memtable's segment and snapshot before publishing either.
    pub async fn flush_collection(&self, collection: &str) -> Result<(), LiteError> {
        self.flush_collection_admitted(collection, None).await
    }

    /// [`Self::flush_collection`] that commits under `permit`, when one is given.
    pub(crate) async fn flush_collection_admitted(
        &self,
        collection: &str,
        permit: Option<&TextMutationPermit>,
    ) -> Result<(), LiteError> {
        let mut prepared = self.prepare_mutation_admitted(collection, permit).await?;
        let state = &mut prepared.candidate;
        if state.mutation.memtable().is_empty() {
            return Ok(());
        }
        let segment_id =
            u32::try_from(state.mutation.next_segment_id()).map_err(|_| LiteError::Storage {
                detail: format!("columnar collection '{collection}' ran out of segment ids"),
            })?;
        let blob_id = state.take_blob_id(collection)?;
        let schema = state.mutation.schema().clone();
        let row_count = state.mutation.memtable().row_count();
        let (_, columns, _) = state.mutation.memtable_mut().drain();
        let bytes = SegmentWriter::new(state.profile_tag(), self.memory.clone())
            .write_segment(&schema, &columns, row_count, None)
            .map_err(columnar_err_to_lite)?;
        state
            .mutation
            .on_memtable_flushed(u64::from(segment_id))
            .map_err(columnar_err_to_lite)?;
        state.segments.push(SegmentMeta {
            segment_id,
            blob_id,
            written_schema: schema,
            row_count: row_count as u64,
        });
        state.memtable_changed();
        store_segment_bytes(self.storage.as_ref(), collection, blob_id, &bytes).await?;
        self.commit_prepared(collection, prepared, &[]).await
    }

    /// Flush a collection when its memtable reaches its threshold.
    pub async fn flush_if_due(&self, collection: &str) -> Result<bool, LiteError> {
        self.flush_if_due_admitted(collection, None).await
    }

    /// [`Self::flush_if_due`] that commits under `permit`, when one is given.
    pub(crate) async fn flush_if_due_admitted(
        &self,
        collection: &str,
        permit: Option<&TextMutationPermit>,
    ) -> Result<bool, LiteError> {
        let due = {
            let state = self.lookup(collection)?;
            Self::lock_state(&state)?.mutation.should_flush()
        };
        if due {
            self.flush_collection_admitted(collection, permit).await?;
        }
        Ok(due)
    }

    /// Flush every collection's memtable.
    pub async fn flush_all(&self) -> Result<(), LiteError> {
        for name in self.collection_names()? {
            self.flush_collection(&name).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::value::Value;

    use super::super::segment_test_storage::SegmentFaultStorage;
    use crate::engine::columnar::ColumnarEngine;
    use crate::query::engine::{test_governor, test_scoped_memory};
    use crate::storage::engine::StorageEngine;

    fn row(i: i64) -> Vec<Value> {
        vec![Value::Integer(i), Value::Integer(i * 10)]
    }

    async fn sorted_rows<S: StorageEngine>(engine: &ColumnarEngine<S>) -> Vec<Vec<Value>> {
        let mut rows = engine.list_rows("c").await.expect("rows");
        rows.sort_by_key(|r| match r.first() {
            Some(Value::Integer(i)) => *i,
            _ => i64::MIN,
        });
        rows
    }

    /// A segment write that fails leaves every row in the memtable. No
    /// segment names the missing blob, in memory or after a restore.
    #[tokio::test]
    async fn a_failed_segment_write_leaves_the_engine_unchanged() {
        let storage = Arc::new(SegmentFaultStorage::open().await);
        let governor = test_governor();
        let memory = || test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
        let engine = ColumnarEngine::new(Arc::clone(&storage), memory());
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .create_collection("c", schema, ColumnarProfile::Plain, false)
            .await
            .expect("create");
        for i in 1..=3 {
            engine.insert("c", &row(i), i).await.expect("insert");
        }
        let expected: Vec<Vec<Value>> = (1..=3).map(row).collect();

        storage.fail_segments.store(true, Ordering::SeqCst);
        let err = engine
            .flush_collection("c")
            .await
            .expect_err("the segment write fails");
        assert!(err.to_string().contains("injected"), "{err}");
        assert_eq!(sorted_rows(&engine).await, expected);
        engine.persist_state("c").await.expect("persist");
        let restored = ColumnarEngine::restore(Arc::clone(&storage), memory())
            .await
            .expect("restore");
        assert_eq!(sorted_rows(&restored).await, expected);

        storage.fail_segments.store(false, Ordering::SeqCst);
        engine.flush_collection("c").await.expect("flush");
        assert_eq!(engine.row_count("c").expect("row count"), 3);
        assert_eq!(sorted_rows(&engine).await, expected);
        let restored = ColumnarEngine::restore(Arc::clone(&storage), memory())
            .await
            .expect("restore");
        assert_eq!(sorted_rows(&restored).await, expected);
    }
}
