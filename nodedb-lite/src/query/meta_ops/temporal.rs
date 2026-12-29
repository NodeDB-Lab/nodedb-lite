// SPDX-License-Identifier: Apache-2.0
//! Temporal audit-retention purge meta-ops.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

#[cfg(feature = "graph")]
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
    #[cfg(feature = "graph")]
    {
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
    #[cfg(not(feature = "graph"))]
    {
        let _ = (engine, collection, cutoff_system_ms);
        Err(LiteError::EngineNotCompiled {
            engine: "graph",
            feature: "graph",
        })
    }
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
    #[cfg(feature = "columnar")]
    {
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
    #[cfg(not(feature = "columnar"))]
    {
        let _ = (engine, permit, collection, cutoff_system_ms);
        Err(LiteError::EngineNotCompiled {
            engine: "columnar",
            feature: "columnar",
        })
    }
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
    #[cfg(feature = "array")]
    {
        let retain_ms = (crate::runtime::now_millis_i64() - cutoff_system_ms).max(0);
        crate::engine::array::ops::compact::compact(
            &engine.array_state,
            &engine.storage,
            array_id,
            Some(retain_ms),
            Some(&engine.fts_state.commits.snapshots),
        )
        .await
    }
    #[cfg(not(feature = "array"))]
    {
        let _ = (engine, array_id, cutoff_system_ms);
        Err(LiteError::EngineNotCompiled {
            engine: "array",
            feature: "array",
        })
    }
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
        if !dropped.is_empty() {
            prepared.bump_structural(&engine.fts_state.commits.snapshots, collection);
        }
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
#[path = "temporal_tests.rs"]
mod tests;
