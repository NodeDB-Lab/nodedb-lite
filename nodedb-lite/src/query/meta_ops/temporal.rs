// SPDX-License-Identifier: Apache-2.0
//! Temporal audit-retention purge meta-ops.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::graph::history as graph_history;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// `TemporalPurgeEdgeStore` — purge superseded edge versions older than cutoff.
///
/// For graph collections declared with `bitemporal=true`, edges are tracked in
/// `Namespace::GraphHistory`. This handler deletes history entries that
/// ended before millisecond `cutoff_system_ms`. Collections that are not
/// bitemporal have no history table and return `rows_affected: 0`.
pub async fn handle_temporal_purge_edge_store<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    _tenant_id: u64,
    collection: &str,
    cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    let rows_affected = graph_history::purge_edge_history_before(
        engine.storage.as_ref(),
        collection,
        ms_to_ordinal_floor(cutoff_system_ms),
    )
    .await?;

    Ok(QueryResult {
        columns: vec!["rows_affected".into()],
        rows: vec![vec![Value::Integer(rows_affected as i64)]],
        rows_affected,
        command: None,
    })
}

/// `TemporalPurgeDocumentStrict` — purge superseded strict-document versions
/// older than `cutoff_system_ms`.
///
/// For strict collections with `bitemporal=true`, each update and delete writes
/// the old row version to `Namespace::StrictHistory`. This handler deletes
/// history entries that ended before millisecond `cutoff_system_ms`.
/// Non-bitemporal collections have no history table and return
/// `rows_affected: 0`.
pub async fn handle_temporal_purge_document_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    _tenant_id: u64,
    collection: &str,
    cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    let rows_affected = engine
        .strict
        .purge_history_before(collection, ms_to_ordinal_floor(cutoff_system_ms))
        .await?;

    Ok(QueryResult {
        columns: vec!["rows_affected".into()],
        rows: vec![vec![Value::Integer(rows_affected as i64)]],
        rows_affected,
        command: None,
    })
}

/// `TemporalPurgeColumnar` — the audit retention of a bitemporal columnar
/// collection.
///
/// Purges every row version that ended at or below the last ordinal of
/// millisecond `cutoff_system_ms`, as Origin does. The version each key
/// shows at the cutoff stays. Segments whose rows the purge removed are
/// rewritten. A collection that is not bitemporal has no audit retention
/// and returns `rows_affected: 0`.
pub async fn handle_temporal_purge_columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    tenant_id: u64,
    collection: &str,
    cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    purge_columnar_admitted(engine, None, tenant_id, collection, cutoff_system_ms).await
}

/// [`handle_temporal_purge_columnar`] under `permit`, the caller's write admission.
pub(crate) async fn purge_columnar_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    _tenant_id: u64,
    collection: &str,
    cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    let rows_affected = engine
        .columnar
        .purge_bitemporal_before_admitted(
            collection,
            nodedb_types::ms_to_ordinal_upper(cutoff_system_ms),
            permit,
        )
        .await?;

    Ok(QueryResult {
        columns: vec!["rows_affected".into()],
        rows: vec![vec![Value::Integer(rows_affected as i64)]],
        rows_affected,
        command: None,
    })
}

/// The first system-time ordinal of millisecond `ms`. A version that ended
/// below it ended before `ms`.
fn ms_to_ordinal_floor(ms: i64) -> i64 {
    ms.saturating_mul(nodedb_types::NANOS_PER_MS)
}

/// `TemporalPurgeCrdt` — compact Loro oplog history up to the given cutoff.
///
/// Calls `CrdtEngine::compact_history()` which replaces the internal LoroDoc
/// oplog with a shallow snapshot, discarding history entries and freeing memory.
/// The current state is fully preserved. The cutoff is advisory — Loro's
/// `compact_history` discards all history before the current frontier, which
/// subsumes the cutoff when all operations before it have been applied.
///
/// Local-only mode keeps no history, so the purge rebuilds each document from
/// its current values.
pub async fn handle_temporal_purge_crdt<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    _tenant_id: u64,
    _collection: &str,
    _cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    handle_temporal_purge_crdt_coordinated(engine, None, _tenant_id, _collection, _cutoff_system_ms)
        .await
}

pub(crate) async fn handle_temporal_purge_crdt_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    _tenant_id: u64,
    _collection: &str,
    _cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    let guard = if permit.is_none() {
        Some(engine.fts_state.admit_mutation().await?)
    } else {
        None
    };
    let result = (|| {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        crdt.compact_history()?;
        Ok(QueryResult {
            columns: vec!["compacted".into()],
            rows: vec![vec![Value::Bool(true)]],
            rows_affected: 1,
            command: None,
        })
    })();
    match guard {
        Some(guard) => guard.finish(result),
        None => result,
    }
}

/// `TemporalPurgeArray` — purge superseded tile versions older than cutoff.
///
/// Derives `audit_retain_ms` from the cutoff (`retain = now - cutoff`, clamped
/// to 0) and calls the array compact op, which merges out-of-horizon tile
/// versions in every segment and rewrites the manifest. `rows_affected` reflects
/// the number of segments rewritten by the compact pass.
pub async fn handle_temporal_purge_array<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    _tenant_id: u64,
    array_id: &str,
    cutoff_system_ms: i64,
) -> Result<QueryResult, LiteError> {
    let retain_ms = (crate::runtime::now_millis_i64() - cutoff_system_ms).max(0);
    let result = crate::engine::array::ops::compact::compact(
        &engine.array_state,
        &engine.storage,
        array_id,
        Some(retain_ms),
    )
    .await?;
    Ok(result)
}

/// `EnforceTimeseriesRetention` — drop the partitions of `collection` older
/// than `decided_ms - max_age_ms`.
///
/// `decided_ms` is the one clock read the sender took, so a repeat of the
/// same request drops at the same cutoff.
pub async fn handle_enforce_timeseries_retention<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    max_age_ms: i64,
    decided_ms: i64,
) -> Result<QueryResult, LiteError> {
    enforce_retention_admitted(engine, None, collection, max_age_ms, decided_ms).await
}

/// [`handle_enforce_timeseries_retention`] under `permit`, the caller's write admission.
pub(crate) async fn enforce_retention_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    max_age_ms: i64,
    decided_ms: i64,
) -> Result<QueryResult, LiteError> {
    let cutoff_ms = decided_ms.saturating_sub(max_age_ms);
    let dropped = {
        let mut prepared =
            crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation::prepare(
                std::sync::Arc::clone(&engine.timeseries),
                &engine.fts_state.commits,
            )
            .await?;
        let dropped = prepared.candidate.purge_before_ms(collection, cutoff_ms);
        prepared
            .commit(
                std::sync::Arc::clone(&engine.storage),
                std::sync::Arc::clone(&engine.fts_state.commits),
                #[cfg(not(target_arch = "wasm32"))]
                Vec::new(),
                std::sync::Arc::clone(&engine.governor),
                permit,
            )
            .await?;
        dropped
    };
    Ok(QueryResult {
        columns: vec!["dropped_partitions".into()],
        rows: vec![vec![Value::Integer(dropped.len() as i64)]],
        rows_affected: dropped.len() as u64,
        command: None,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::value::Value;

    use crate::PagedbStorageDefault;
    use crate::engine::array::engine::ArrayEngineState;
    use crate::engine::columnar::ColumnarEngine;
    use crate::engine::crdt::CrdtEngine;
    use crate::engine::fts::FtsState;
    use crate::engine::htap::HtapBridge;
    use crate::engine::strict::StrictEngine;
    use crate::engine::vector::VectorState;
    use crate::query::engine::{LiteQueryEngine, LiteQueryEngineParams};

    use super::*;

    fn make_engine(storage: Arc<PagedbStorageDefault>) -> LiteQueryEngine<PagedbStorageDefault> {
        let crdt = Arc::new(Mutex::new(
            CrdtEngine::new(1).expect("CrdtEngine::new failed in test"),
        ));
        let governor = crate::query::engine::test_governor();
        let strict = Arc::new(StrictEngine::new(Arc::clone(&storage)));
        let columnar = Arc::new(ColumnarEngine::new(
            Arc::clone(&storage),
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Columnar),
        ));
        let htap = Arc::new(HtapBridge::new());
        let timeseries = Arc::new(Mutex::new(
            crate::engine::timeseries::engine::TimeseriesEngine::new(),
        ));
        let vector_state = Arc::new(VectorState::new(
            Arc::clone(&storage),
            50,
            crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Vector),
        ));
        let array_state = Arc::new(tokio::sync::Mutex::new(ArrayEngineState::new()));
        let fts_state = Arc::new(FtsState::new(Arc::clone(&governor)));
        let spatial = Arc::new(Mutex::new(
            crate::engine::spatial::SpatialIndexManager::new(
                crate::query::engine::test_scoped_memory(&governor, nodedb_mem::EngineId::Spatial),
            ),
        ));
        LiteQueryEngine::new(LiteQueryEngineParams {
            crdt,
            strict,
            columnar,
            htap,
            storage,
            timeseries,
            vector_state,
            array_state,
            fts_state,
            sparse_state: Arc::new(crate::engine::sparse_vector::SparseVectorState::new()),
            spatial,
            csr: Arc::new(Mutex::new(std::collections::HashMap::new())),
            governor,
            kv_local: crate::query::engine::test_kv_local(),
        })
    }

    #[tokio::test]
    async fn strict_bitemporal_purge_removes_superseded_rows() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            PagedbStorageDefault::open(
                dir.path().join("test.pagedb"),
                crate::storage::encryption::Encryption::Plaintext,
            )
            .await
            .unwrap(),
        );
        let engine = make_engine(Arc::clone(&storage));

        // Create a bitemporal strict collection.
        let user_cols = vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("name", ColumnType::String),
        ];
        let schema = StrictSchema::new_bitemporal(user_cols).unwrap();
        engine
            .strict
            .create_collection("users", schema)
            .await
            .unwrap();

        // Insert a row. The engine stamps slot 0 with a system-time ordinal.
        let now = crate::runtime::now_millis_i64();
        let row = vec![
            Value::Integer(now),           // __system_from_ms
            Value::Integer(0),             // __valid_from_ms
            Value::Integer(i64::MAX),      // __valid_until_ms
            Value::Integer(42),            // id
            Value::String("alice".into()), // name
        ];
        engine
            .strict
            .insert(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "users",
                &row,
            )
            .await
            .unwrap();

        // Delete the row — records a history supersession entry.
        engine
            .strict
            .delete(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "users",
                &Value::Integer(42),
            )
            .await
            .unwrap();

        // Purge with a cutoff far in the future — must remove the superseded entry.
        let far_future: i64 = 9_999_999_999_999;
        let result = handle_temporal_purge_document_strict(&engine, 0, "users", far_future)
            .await
            .unwrap();

        assert!(
            result.rows_affected >= 1,
            "expected rows_affected >= 1, got {}",
            result.rows_affected
        );
    }

    #[tokio::test]
    async fn strict_non_bitemporal_purge_returns_zero() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            PagedbStorageDefault::open(
                dir.path().join("test.pagedb"),
                crate::storage::encryption::Encryption::Plaintext,
            )
            .await
            .unwrap(),
        );
        let engine = make_engine(Arc::clone(&storage));

        let cols = vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()];
        let schema = StrictSchema::new(cols).unwrap();
        engine
            .strict
            .create_collection("plain", schema)
            .await
            .unwrap();

        let result = handle_temporal_purge_document_strict(&engine, 0, "plain", 9_999_999_999)
            .await
            .unwrap();
        assert_eq!(result.rows_affected, 0);
    }

    #[tokio::test]
    async fn columnar_non_bitemporal_purge_returns_zero() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            PagedbStorageDefault::open(
                dir.path().join("test.pagedb"),
                crate::storage::encryption::Encryption::Plaintext,
            )
            .await
            .unwrap(),
        );
        let engine = make_engine(Arc::clone(&storage));

        let schema = nodedb_types::columnar::ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ])
        .unwrap();
        engine
            .columnar
            .create_collection(
                "metrics",
                schema,
                nodedb_types::columnar::ColumnarProfile::Plain,
                false,
            )
            .await
            .unwrap();

        let result = handle_temporal_purge_columnar(&engine, 0, "metrics", 9_999_999_999)
            .await
            .unwrap();
        assert_eq!(result.rows_affected, 0);
    }

    #[tokio::test]
    async fn columnar_bitemporal_purge_removes_tombstoned_segments() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            PagedbStorageDefault::open(
                dir.path().join("test.pagedb"),
                crate::storage::encryption::Encryption::Plaintext,
            )
            .await
            .unwrap(),
        );
        let engine = make_engine(Arc::clone(&storage));

        let schema = nodedb_types::columnar::ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("val", ColumnType::Int64),
        ])
        .unwrap();
        engine
            .columnar
            .create_collection(
                "events",
                schema,
                nodedb_types::columnar::ColumnarProfile::Plain,
                true,
            )
            .await
            .unwrap();

        // Insert and flush a row so a segment exists.
        engine
            .columnar
            .insert(
                "events",
                &[
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::Integer(1),
                    Value::Integer(100),
                ],
                1_000,
            )
            .await
            .unwrap();
        engine.columnar.flush_collection("events").await.unwrap();

        // Delete the row: its version ends and stays as history.
        engine
            .columnar
            .delete("events", &Value::Integer(1), 2_000)
            .await
            .unwrap();

        // A bitemporal collection keeps its history through compaction.
        assert!(
            !engine
                .columnar
                .try_compact_collection("events")
                .await
                .unwrap()
        );
        assert_eq!(engine.columnar.row_count("events").expect("row count"), 1);

        // The audit purge at a far-future cutoff removes the ended version
        // and the segment it emptied.
        let result = handle_temporal_purge_columnar(&engine, 0, "events", 9_999_999_999_999)
            .await
            .unwrap();

        assert_eq!(result.rows_affected, 1, "the ended version is purged");
        assert_eq!(engine.columnar.row_count("events").expect("row count"), 0);
    }

    #[tokio::test]
    async fn graph_non_bitemporal_purge_returns_zero() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            PagedbStorageDefault::open(
                dir.path().join("test.pagedb"),
                crate::storage::encryption::Encryption::Plaintext,
            )
            .await
            .unwrap(),
        );
        let engine = make_engine(Arc::clone(&storage));

        // Collection "social" has no bitemporal flag set — returns 0.
        let result = handle_temporal_purge_edge_store(&engine, 0, "social", 9_999_999_999)
            .await
            .unwrap();
        assert_eq!(result.rows_affected, 0);
    }

    #[tokio::test]
    async fn strict_bitemporal_purge_cutoff_before_deletion_retains_history() {
        let dir = tempfile::tempdir().unwrap();
        let storage = Arc::new(
            PagedbStorageDefault::open(
                dir.path().join("test.pagedb"),
                crate::storage::encryption::Encryption::Plaintext,
            )
            .await
            .unwrap(),
        );
        let engine = make_engine(Arc::clone(&storage));

        let user_cols = vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()];
        let schema = StrictSchema::new_bitemporal(user_cols).unwrap();
        engine
            .strict
            .create_collection("users2", schema)
            .await
            .unwrap();

        let now = crate::runtime::now_millis_i64();
        let row = vec![
            Value::Integer(now),
            Value::Integer(0),
            Value::Integer(i64::MAX),
            Value::Integer(99),
        ];
        engine
            .strict
            .insert(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "users2",
                &row,
            )
            .await
            .unwrap();
        engine
            .strict
            .delete(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "users2",
                &Value::Integer(99),
            )
            .await
            .unwrap();

        // Purge with a cutoff of 1 ms (in the past) — should retain everything.
        let result = handle_temporal_purge_document_strict(&engine, 0, "users2", 1)
            .await
            .unwrap();

        assert_eq!(
            result.rows_affected, 0,
            "cutoff before deletion should retain history"
        );
    }
}
