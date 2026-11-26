// SPDX-License-Identifier: Apache-2.0

//! Durable state of a columnar collection.
//!
//! `{collection}:state` holds the `MutationEngine` snapshot: the memtable,
//! the primary-key and closed-key indexes, every delete bitmap, every row's
//! version stamps, and every version chain. `{collection}:meta` holds the
//! flushed segment list with each segment's blob id. Both are written in one
//! batch, so a restore never sees stamps for a segment list they do not
//! belong to. Segment bytes are written before the batch that names them.

use nodedb_columnar::mutation::{ColumnarEngineSnapshot, MutationEngine};
use nodedb_types::Namespace;

use super::state::{CollectionState, ColumnarEngine};
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};

/// The storage key of a collection's engine snapshot.
pub(super) fn state_key(collection: &str) -> String {
    format!("{collection}:state")
}

/// The storage key of a collection's segment list.
pub(super) fn meta_key(collection: &str) -> String {
    format!("{collection}:meta")
}

/// Decode a persisted engine snapshot. Segment bytes live apart, so the
/// snapshot carries no flushed segment blobs.
pub(super) fn decode_state(collection: &str, bytes: &[u8]) -> Result<MutationEngine, LiteError> {
    let snapshot: ColumnarEngineSnapshot =
        zerompk::from_msgpack(bytes).map_err(|e| LiteError::Storage {
            detail: format!("columnar state of '{collection}' does not decode: {e}"),
        })?;
    let (engine, _, _) =
        MutationEngine::from_snapshot(snapshot).map_err(|e| LiteError::Storage {
            detail: format!("columnar state of '{collection}' does not restore: {e}"),
        })?;
    Ok(engine)
}

/// The writes that persist `state`: its engine snapshot and segment list.
pub(super) fn state_ops(
    collection: &str,
    state: &CollectionState,
) -> Result<Vec<WriteOp>, LiteError> {
    let snapshot = state
        .mutation
        .export_snapshot(&[], &[])
        .map_err(|e| LiteError::Storage {
            detail: format!("export columnar state of '{collection}': {e}"),
        })?;
    let state_bytes = zerompk::to_msgpack_vec(&snapshot).map_err(|e| LiteError::Serialization {
        detail: format!("encode columnar state of '{collection}': {e}"),
    })?;
    let meta_bytes =
        zerompk::to_msgpack_vec(&state.segment_list()).map_err(|e| LiteError::Serialization {
            detail: format!("encode segment list of '{collection}': {e}"),
        })?;
    Ok(vec![
        WriteOp::Put {
            ns: Namespace::Columnar,
            key: state_key(collection).into_bytes(),
            value: state_bytes,
        },
        WriteOp::Put {
            ns: Namespace::Columnar,
            key: meta_key(collection).into_bytes(),
            value: meta_bytes,
        },
    ])
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Persist the state of `collection` when it changed since the last
    /// persist. Returns whether a write ran.
    ///
    /// A failed write marks the state changed again, so the next call
    /// retries it.
    pub async fn persist_state(&self, collection: &str) -> Result<bool, LiteError> {
        let _lease = self.preparation_lease(collection).await?;
        self.persist_state_leased(collection).await
    }

    pub(in crate::engine::columnar) async fn persist_state_leased(
        &self,
        collection: &str,
    ) -> Result<bool, LiteError> {
        let state_arc = self.lookup(collection)?;
        let ops = {
            let mut s = Self::lock_state(&state_arc)?;
            if !s.dirty {
                return Ok(false);
            }
            let ops = state_ops(collection, &s)?;
            s.dirty = false;
            ops
        };
        if let Err(e) = self.storage.batch_write(&ops).await {
            Self::lock_state(&state_arc)?.dirty = true;
            return Err(e);
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_columnar::VersionCut;
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarProfile, ColumnarSchema};
    use nodedb_types::value::Value;

    use crate::PagedbStorageMem;
    use crate::engine::columnar::ColumnarEngine;
    use crate::query::engine::{test_governor, test_scoped_memory};

    /// Every version, its stamps, and the memtable survive a restore.
    #[tokio::test]
    async fn versions_survive_a_restore() {
        let storage = Arc::new(PagedbStorageMem::open_in_memory().await.expect("storage"));
        let governor = test_governor();
        let memory = || test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar);
        let engine = ColumnarEngine::new(Arc::clone(&storage), memory());
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Int64),
        ])
        .expect("schema");
        engine
            .create_collection("h", schema, ColumnarProfile::Plain, true)
            .await
            .expect("create");
        let row = |v: i64| {
            vec![
                Value::Null,
                Value::Null,
                Value::Null,
                Value::Integer(1),
                Value::Integer(v),
            ]
        };
        let stored = |stamp: i64, v: i64| {
            vec![
                Value::Integer(stamp),
                Value::Integer(i64::MIN),
                Value::Integer(i64::MAX),
                Value::Integer(1),
                Value::Integer(v),
            ]
        };
        engine.insert("h", &row(1), 100).await.expect("insert");
        engine.flush_collection("h").await.expect("flush");
        engine
            .update("h", &Value::Integer(1), &row(2), 200)
            .await
            .expect("update");
        engine.persist_state("h").await.expect("persist");

        let restored = ColumnarEngine::restore(Arc::clone(&storage), memory())
            .await
            .expect("restore");
        let at = |cut| {
            let restored = &restored;
            async move {
                restored
                    .scan_versions("h", cut)
                    .await
                    .expect("scan")
                    .into_iter()
                    .map(|r| (r.sys_from, r.values))
                    .collect::<Vec<_>>()
            }
        };
        assert_eq!(at(VersionCut::At(150)).await, vec![(100, stored(100, 1))]);
        assert_eq!(at(VersionCut::Current).await, vec![(200, stored(200, 2))]);
        assert_eq!(at(VersionCut::All).await.len(), 2);
    }
}
