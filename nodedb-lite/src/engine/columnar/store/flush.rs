// SPDX-License-Identifier: Apache-2.0

//! Memtable segment writes and collection flushing.
//!
//! A flush copies the memtable under the lock and leaves it in place. The
//! segment bytes go to a fresh blob with the lock dropped. The engine
//! drains the memtable and names the blob only after the bytes are stored.
//! So a failed write leaves the engine as it was before the flush.

use std::sync::{Arc, Mutex};

use super::segments::{columnar_err_to_lite, remove_segment_bytes, store_segment_bytes};
use super::state::{CollectionState, ColumnarEngine, SegmentMeta};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;
use nodedb_columnar::memtable::{ColumnData, DICT_ENCODE_MAX_CARDINALITY};
use nodedb_columnar::writer::SegmentWriter;
use nodedb_types::columnar::ColumnarSchema;

/// A flush captured under the lock: a copy of the memtable and the ids its
/// segment takes.
struct FlushPlan {
    segment_id: u32,
    blob_id: u32,
    memtable_epoch: u64,
    profile_tag: u8,
    schema: ColumnarSchema,
    columns: Vec<ColumnData>,
    row_count: usize,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Flush the memtable for a collection to a new segment.
    ///
    /// The memtable rows keep their version stamps, delete marks, and chain
    /// entries in the new segment. The segment bytes are written first, then
    /// the engine state and segment list in one batch.
    ///
    /// A write to the memtable while the bytes are stored keeps the
    /// memtable in place, and the next flush writes it. A failed write
    /// changes no engine state.
    pub async fn flush_collection(&self, collection: &str) -> Result<(), LiteError> {
        let state_arc = self.lookup(collection)?;
        let Some(plan) = Self::plan_flush(&state_arc, collection)? else {
            return Ok(());
        };

        // Encoding and storage I/O run with the lock dropped.
        let encoded = SegmentWriter::new(plan.profile_tag, self.memory.clone()).write_segment(
            &plan.schema,
            &plan.columns,
            plan.row_count,
            None,
        );
        let stored = match encoded {
            Ok(bytes) => {
                store_segment_bytes(&*self.storage, collection, plan.blob_id, &bytes).await
            }
            Err(e) => Err(columnar_err_to_lite(e)),
        };
        if let Err(error) = stored {
            Self::lock_state(&state_arc)?.return_blob_id(plan.blob_id);
            return Err(error);
        }

        if !Self::install_flush(&state_arc, &plan)? {
            remove_segment_bytes(&*self.storage, collection, plan.blob_id).await?;
            Self::lock_state(&state_arc)?.return_blob_id(plan.blob_id);
            return Ok(());
        }
        self.persist_state(collection).await?;
        Ok(())
    }

    /// Copy the memtable of `state_arc` and take the ids of its segment.
    /// `None` for an empty memtable.
    fn plan_flush(
        state_arc: &Arc<Mutex<CollectionState>>,
        collection: &str,
    ) -> Result<Option<FlushPlan>, LiteError> {
        let mut s = Self::lock_state(state_arc)?;
        let memtable = s.mutation.memtable();
        if memtable.is_empty() {
            return Ok(None);
        }
        let segment_id =
            u32::try_from(s.mutation.next_segment_id()).map_err(|_| LiteError::Storage {
                detail: format!("columnar collection '{collection}' ran out of segment ids"),
            })?;
        // The copy dictionary-encodes low-cardinality strings, as a drain
        // of the memtable does.
        let columns: Vec<ColumnData> = memtable
            .columns()
            .iter()
            .map(|col| {
                ColumnData::try_dict_encode(col, DICT_ENCODE_MAX_CARDINALITY)
                    .unwrap_or_else(|| col.clone())
            })
            .collect();
        let schema = memtable.schema().clone();
        let row_count = memtable.row_count();
        let blob_id = s.take_blob_id(collection)?;
        Ok(Some(FlushPlan {
            segment_id,
            blob_id,
            memtable_epoch: s.memtable_epoch,
            profile_tag: s.profile_tag(),
            schema,
            columns,
            row_count,
        }))
    }

    /// Drain the memtable into the stored segment of `plan`. Returns
    /// `false`, and changes nothing, when the memtable changed since the
    /// plan.
    fn install_flush(
        state_arc: &Arc<Mutex<CollectionState>>,
        plan: &FlushPlan,
    ) -> Result<bool, LiteError> {
        let mut s = Self::lock_state(state_arc)?;
        if s.memtable_epoch != plan.memtable_epoch
            || s.mutation.next_segment_id() != u64::from(plan.segment_id)
        {
            return Ok(false);
        }
        drop(s.mutation.memtable_mut().drain());
        s.mutation
            .on_memtable_flushed(u64::from(plan.segment_id))
            .map_err(|e| LiteError::Storage {
                detail: format!("on_memtable_flushed: {e}"),
            })?;
        s.segments.push(SegmentMeta {
            segment_id: plan.segment_id,
            blob_id: plan.blob_id,
            row_count: plan.row_count as u64,
        });
        s.memtable_changed();
        Ok(true)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use async_trait::async_trait;
    use nodedb_types::Namespace;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::value::Value;

    use crate::PagedbStorageMem;
    use crate::engine::columnar::ColumnarEngine;
    use crate::error::LiteError;
    use crate::query::engine::{test_governor, test_scoped_memory};
    use crate::storage::engine::{KvPair, StorageEngine, WriteOp};

    /// In-memory storage that refuses segment byte writes while
    /// `fail_segments` is set.
    struct SegmentFaultStorage {
        inner: PagedbStorageMem,
        fail_segments: AtomicBool,
    }

    #[async_trait]
    impl StorageEngine for SegmentFaultStorage {
        async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
            self.inner.get(ns, key).await
        }
        async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
            let segment = ns == Namespace::Columnar && key.windows(5).any(|w| w == b":seg:");
            if segment && self.fail_segments.load(Ordering::SeqCst) {
                return Err(LiteError::Storage {
                    detail: "injected segment write error".into(),
                });
            }
            self.inner.put(ns, key, value).await
        }
        async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
            self.inner.delete(ns, key).await
        }
        async fn scan_prefix(
            &self,
            ns: Namespace,
            prefix: &[u8],
        ) -> Result<Vec<KvPair>, LiteError> {
            self.inner.scan_prefix(ns, prefix).await
        }
        async fn scan_range(
            &self,
            ns: Namespace,
            start: &[u8],
            limit: usize,
        ) -> Result<Vec<KvPair>, LiteError> {
            self.inner.scan_range(ns, start, limit).await
        }
        async fn scan_range_bounded(
            &self,
            ns: Namespace,
            start: Option<&[u8]>,
            end: Option<&[u8]>,
            limit: Option<usize>,
        ) -> Result<Vec<KvPair>, LiteError> {
            self.inner.scan_range_bounded(ns, start, end, limit).await
        }
        async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
            self.inner.batch_write(ops).await
        }
        async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
            self.inner.count(ns).await
        }
    }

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
        let storage = Arc::new(SegmentFaultStorage {
            inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
            fail_segments: AtomicBool::new(false),
        });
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
            engine.insert("c", &row(i), i).expect("insert");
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
        assert_eq!(engine.row_count("c"), 3);
        assert_eq!(sorted_rows(&engine).await, expected);
        let restored = ColumnarEngine::restore(Arc::clone(&storage), memory())
            .await
            .expect("restore");
        assert_eq!(sorted_rows(&restored).await, expected);
    }
}
