// SPDX-License-Identifier: Apache-2.0
//! Complete-key UPSERT resolves assignments under the collection mutation lock.

use nodedb_types::Value;

use super::decode::decoded_column_value;
use super::segments::{columnar_err_to_lite, load_segment_bytes};
use super::state::{CollectionState, ColumnarEngine};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Resolve one post-image against a private candidate and commit it durably.
    pub(crate) async fn upsert_with(
        &self,
        collection: &str,
        incoming: &[Value],
        system_from: Option<i64>,
        resolve: impl FnOnce(Option<&[Value]>) -> Result<Vec<Value>, LiteError>,
    ) -> Result<Vec<Value>, LiteError> {
        let mut prepared = self.prepare_mutation(collection).await?;
        let values = prepared
            .upsert_with(
                self.storage.as_ref(),
                collection,
                incoming,
                system_from,
                resolve,
            )
            .await?;
        self.commit_prepared(collection, prepared, std::slice::from_ref(&values))
            .await?;
        Ok(values)
    }
}

impl super::prepared::PreparedColumnarMutation {
    pub(crate) async fn upsert_with<S: StorageEngine>(
        &mut self,
        storage: &S,
        collection: &str,
        incoming: &[Value],
        system_from: Option<i64>,
        resolve: impl FnOnce(Option<&[Value]>) -> Result<Vec<Value>, LiteError>,
    ) -> Result<Vec<Value>, LiteError> {
        let state = &mut self.candidate;
        let key = checked_key(state, collection, incoming)?;
        let stored = match state.mutation.pk_index().get(&key).copied() {
            None => None,
            Some(location) if location.segment_id == state.mutation.memtable_segment_id() => state
                .mutation
                .lookup_memtable_row_by_pk(&key)
                .map_err(columnar_err_to_lite)?,
            Some(location) => {
                let meta = state
                    .segments
                    .iter()
                    .find(|meta| u64::from(meta.segment_id) == location.segment_id)
                    .ok_or_else(|| LiteError::Storage {
                        detail: format!(
                            "columnar collection '{collection}' references missing segment {}",
                            location.segment_id
                        ),
                    })?;
                let bytes = load_segment_bytes(storage, collection, meta.blob_id)
                    .await?
                    .ok_or_else(|| LiteError::Storage {
                        detail: format!(
                            "columnar collection '{collection}' segment {} is missing",
                            meta.segment_id
                        ),
                    })?;
                let reader = nodedb_columnar::reader::SegmentReader::open(&bytes)
                    .map_err(columnar_err_to_lite)?;
                if reader.row_count() != meta.row_count
                    || u64::from(location.row_index) >= reader.row_count()
                {
                    return Err(LiteError::Storage {
                        detail: format!(
                            "columnar collection '{collection}' segment {} has an invalid row count",
                            meta.segment_id
                        ),
                    });
                }
                Some(
                    state
                        .mutation
                        .schema()
                        .columns
                        .iter()
                        .enumerate()
                        .map(|(index, _)| {
                            if index >= reader.column_count() {
                                return Ok(Value::Null);
                            }
                            let column = reader.read_column(index).map_err(columnar_err_to_lite)?;
                            Ok(decoded_column_value(&column, location.row_index as usize))
                        })
                        .collect::<Result<Vec<_>, LiteError>>()?,
                )
            }
        };
        let values = resolve(stored.as_deref())?;
        commit(state, collection, &key, values, system_from)
    }
}

fn checked_key(
    state: &CollectionState,
    collection: &str,
    values: &[Value],
) -> Result<Vec<u8>, LiteError> {
    for (column, value) in state.mutation.schema().columns.iter().zip(values) {
        if column.primary_key && matches!(value, Value::Null) {
            return Err(LiteError::NotNullViolation {
                collection: collection.into(),
                column: column.name.clone(),
            });
        }
    }
    state
        .mutation
        .encode_pk_from_row(values)
        .map_err(columnar_err_to_lite)
}

fn commit(
    state: &mut CollectionState,
    collection: &str,
    key: &[u8],
    values: Vec<Value>,
    system_from: Option<i64>,
) -> Result<Vec<Value>, LiteError> {
    if checked_key(state, collection, &values)? != key {
        return Err(LiteError::Unsupported {
            detail: "UPSERT cannot change the complete primary key".into(),
        });
    }
    state
        .mutation
        .insert(
            &values,
            system_from.unwrap_or_else(crate::runtime::next_system_ordinal),
        )
        .map_err(columnar_err_to_lite)?;
    state.memtable_changed();
    Ok(values)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};

    #[tokio::test]
    async fn complete_key_conflicts_read_the_bound_row_before_and_after_flush() {
        let storage = std::sync::Arc::new(
            crate::PagedbStorageMem::open_in_memory()
                .await
                .expect("storage"),
        );
        let governor = crate::query::engine::test_governor();
        let memory =
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
        let engine = ColumnarEngine::new(storage, memory);
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("tenant", ColumnType::String).with_primary_key(),
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("n", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .create_collection("composite", schema, ColumnarProfile::Plain, true)
            .await
            .expect("create");
        let row = |id, n| {
            vec![
                Value::String("same".into()),
                Value::Integer(id),
                Value::Integer(n),
            ]
        };
        engine
            .insert("composite", &row(1, 10), 1)
            .await
            .expect("first");
        engine
            .insert("composite", &row(2, 20), 2)
            .await
            .expect("second");
        for flush in [false, true] {
            if flush {
                engine.flush_collection("composite").await.expect("flush");
            }
            let proposed = row(2, 3);
            let written = engine
                .upsert_with("composite", &proposed, None, |stored| {
                    let mut stored = stored.expect("stored complete key").to_vec();
                    assert_eq!(stored[1], Value::Integer(2));
                    let Value::Integer(n) = stored[2] else {
                        panic!("integer n")
                    };
                    stored[2] = Value::Integer(n + 3);
                    Ok(stored)
                })
                .await
                .expect("upsert");
            assert_eq!(written, row(2, if flush { 26 } else { 23 }));
        }
        let mut rows = engine.list_rows("composite").await.expect("rows");
        rows.sort_by_key(|row| match row[1] {
            Value::Integer(id) => id,
            _ => 0,
        });
        assert_eq!(rows, vec![row(1, 10), row(2, 26)]);
        let error = engine
            .upsert_with("composite", &row(2, 0), None, |stored| {
                let mut row = stored.expect("stored").to_vec();
                row[0] = Value::String("changed".into());
                Ok(row)
            })
            .await
            .expect_err("complete key change");
        assert!(matches!(error, LiteError::Unsupported { .. }));
        assert_eq!(engine.list_rows("composite").await.expect("rows").len(), 2);
    }

    #[tokio::test]
    async fn segment_assignment_holds_the_collection_lease_until_publication() {
        use super::super::segment_test_storage::SegmentFaultStorage;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let storage = Arc::new(SegmentFaultStorage::open().await);
        let governor = crate::query::engine::test_governor();
        let memory =
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
        let engine = ColumnarEngine::new(Arc::clone(&storage), memory);
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("n", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .create_collection("counts", schema, ColumnarProfile::Plain, true)
            .await
            .expect("create");
        engine
            .insert(
                "counts",
                &[Value::Integer(1), Value::Integer(10)],
                crate::runtime::next_system_ordinal(),
            )
            .await
            .expect("initial row");
        engine.flush_collection("counts").await.expect("flush");
        storage.pause_segment_read.store(true, Ordering::SeqCst);
        let calls = AtomicUsize::new(0);
        let incoming = [Value::Integer(1), Value::Integer(0)];
        let upsert = engine.upsert_with("counts", &incoming, None, |stored| {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                stored,
                Some([Value::Integer(1), Value::Integer(10)].as_slice())
            );
            Ok(vec![Value::Integer(1), Value::Integer(21)])
        });
        let intervening = async {
            storage.read_entered.notified().await;
            let mut next = Box::pin(engine.prepare_mutation("counts"));
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(10), &mut next)
                    .await
                    .is_err()
            );
            storage.resume_read.notify_one();
            let prepared = next.await.expect("next candidate");
            let stored = prepared
                .candidate
                .mutation
                .lookup_memtable_row_by_pk(
                    &prepared
                        .candidate
                        .mutation
                        .encode_pk_from_row(&incoming)
                        .expect("key"),
                )
                .expect("row");
            assert_eq!(stored, Some(vec![Value::Integer(1), Value::Integer(21)]));
            drop(prepared);
        };
        let (written, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(upsert, intervening)
        })
        .await
        .expect("paused read completes");
        assert_eq!(
            written.expect("upsert"),
            vec![Value::Integer(1), Value::Integer(21)]
        );
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        let rows = engine
            .scan_versions("counts", nodedb_columnar::VersionCut::Current)
            .await
            .expect("current rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values, vec![Value::Integer(1), Value::Integer(21)]);
    }
}
