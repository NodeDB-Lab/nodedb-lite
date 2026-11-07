// SPDX-License-Identifier: Apache-2.0
//! Complete-key UPSERT resolves assignments under the collection mutation lock.

use nodedb_types::Value;

use super::decode::decoded_column_value;
use super::segments::{columnar_err_to_lite, load_segment_bytes};
use super::state::{CollectionState, ColumnarEngine};
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Resolve one post-image against the current complete-key row, then insert atomically.
    /// Segment reads retry when another mutation changes the captured row.
    pub(crate) async fn upsert_with(
        &self,
        collection: &str,
        incoming: &[Value],
        system_from: Option<i64>,
        resolve: impl FnOnce(Option<&[Value]>) -> Result<Vec<Value>, LiteError>,
    ) -> Result<Vec<Value>, LiteError> {
        let state_arc = self.lookup(collection)?;
        loop {
            let (key, location, sys_from, meta, schema) = {
                let mut state = Self::lock_state(&state_arc)?;
                let key = checked_key(&state, collection, incoming)?;
                let location = state.mutation.pk_index().get(&key).copied();
                match location {
                    None => {
                        let values = resolve(None)?;
                        return commit(&mut state, collection, &key, values, system_from);
                    }
                    Some(location)
                        if location.segment_id == state.mutation.memtable_segment_id() =>
                    {
                        let stored = state
                            .mutation
                            .lookup_memtable_row_by_pk(&key)
                            .map_err(columnar_err_to_lite)?;
                        let values = resolve(stored.as_deref())?;
                        return commit(&mut state, collection, &key, values, system_from);
                    }
                    Some(location) => {
                        let meta = state
                            .segments
                            .iter()
                            .find(|meta| u64::from(meta.segment_id) == location.segment_id)
                            .cloned()
                            .ok_or_else(|| LiteError::Storage {
                                detail: format!(
                                    "columnar collection '{collection}' primary key references missing segment {}",
                                    location.segment_id
                                ),
                            })?;
                        let sys_from = state.mutation.sys_from_at(location);
                        (
                            key,
                            location,
                            sys_from,
                            meta,
                            state.mutation.schema().clone(),
                        )
                    }
                }
            };
            let bytes = load_segment_bytes(self.storage.as_ref(), collection, meta.blob_id).await?;
            let stored = bytes
                .as_deref()
                .map(|bytes| {
                    let reader = nodedb_columnar::reader::SegmentReader::open(bytes)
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
                    schema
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
                        .collect::<Result<Vec<_>, LiteError>>()
                })
                .transpose();
            let mut state = Self::lock_state(&state_arc)?;
            let unchanged = state.mutation.pk_index().get(&key) == Some(&location)
                && state.mutation.sys_from_at(location) == sys_from
                && state.mutation.schema() == &schema
                && state.segments.iter().any(|current| {
                    current.segment_id == meta.segment_id
                        && current.blob_id == meta.blob_id
                        && current.row_count == meta.row_count
                });
            if !unchanged {
                continue;
            }
            let stored = stored?.ok_or_else(|| LiteError::Storage {
                detail: format!(
                    "columnar collection '{collection}' segment {} is missing",
                    meta.segment_id
                ),
            })?;
            let values = resolve(Some(&stored))?;
            return commit(&mut state, collection, &key, values, system_from);
        }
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
        engine.insert("composite", &row(1, 10), 1).expect("first");
        engine.insert("composite", &row(2, 20), 2).expect("second");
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
    async fn stale_segment_read_retries_before_resolving_the_assignment_once() {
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
            .expect("initial row");
        engine.flush_collection("counts").await.expect("flush");
        storage.pause_segment_read.store(true, Ordering::SeqCst);
        let calls = AtomicUsize::new(0);
        let incoming = [Value::Integer(1), Value::Integer(0)];
        let upsert = engine.upsert_with("counts", &incoming, None, |stored| {
            calls.fetch_add(1, Ordering::SeqCst);
            assert_eq!(
                stored,
                Some([Value::Integer(1), Value::Integer(20)].as_slice())
            );
            Ok(vec![Value::Integer(1), Value::Integer(21)])
        });
        let intervening = async {
            storage.read_entered.notified().await;
            let stamp = crate::runtime::next_system_ordinal();
            engine
                .insert("counts", &[Value::Integer(1), Value::Integer(20)], stamp)
                .expect("intervening write");
            storage.resume_read.notify_one();
            stamp
        };
        let (written, stamp) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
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
        assert!(
            rows[0].sys_from > stamp,
            "post-image follows the intervening write"
        );
    }
}
