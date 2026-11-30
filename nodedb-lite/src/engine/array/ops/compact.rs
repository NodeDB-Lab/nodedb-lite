// SPDX-License-Identifier: Apache-2.0

//! `ArrayOp::Compact` handler for NodeDB-Lite.
//!
//! Delegates to `crate::engine::array::retention::run_retention` to merge
//! out-of-horizon tile-versions per segment and rewrite the manifest.
//! When `audit_retain_ms` is `None` the array has no retention policy and
//! compact is a no-op (returns `rows_affected = 0`).

use std::sync::Arc;

use nodedb_types::result::QueryResult;

use crate::engine::array::engine::ArrayEngineState;
use crate::error::LiteError;
use crate::runtime::now_millis_i64;
use crate::storage::engine::StorageEngine;
use crate::storage::snapshot::SnapshotCore;

/// Execute `ArrayOp::Compact` for the Lite engine.
///
/// If `audit_retain_ms` is `Some`, runs retention merge across every segment
/// in the manifest and updates the manifest via CoW. `rows_affected` is set
/// to the number of segments rewritten.
///
/// If `audit_retain_ms` is `None`, no merge is needed and the call returns
/// immediately with `rows_affected = 0`.
pub async fn compact<S: StorageEngine>(
    array_state: &Arc<tokio::sync::Mutex<ArrayEngineState>>,
    storage: &Arc<S>,
    name: &str,
    audit_retain_ms: Option<i64>,
    snapshots: Option<&Arc<SnapshotCore>>,
) -> Result<QueryResult, LiteError> {
    let retain_ms = match audit_retain_ms {
        Some(r) => r,
        None => {
            return Ok(QueryResult {
                columns: vec!["segments_rewritten".to_string()],
                rows: vec![vec![nodedb_types::value::Value::Integer(0)]],
                rows_affected: 0,
                command: None,
            });
        }
    };

    let now_ms = now_millis_i64();

    let (schema, schema_hash, mut manifest, engine_snapshots) = {
        let state = array_state.lock().await;
        let arr = state
            .arrays
            .get(name)
            .ok_or_else(|| LiteError::BadRequest {
                detail: format!("array '{name}' not found"),
            })?;
        (
            arr.schema.clone(),
            arr.schema_hash,
            arr.manifest.clone(),
            state.snapshots_ref().cloned(),
        )
    };
    let effective_snapshots = engine_snapshots.as_ref().or(snapshots).map(Arc::as_ref);
    let rewritten = crate::engine::array::retention::run_retention(
        storage,
        name,
        &mut manifest,
        &schema,
        schema_hash,
        retain_ms,
        now_ms,
        effective_snapshots,
    )
    .await?;

    if rewritten > 0 {
        {
            let mut state = array_state.lock().await;
            if state.arrays.contains_key(name) {
                state.mutate_array_sync(
                    name,
                    || format!("array '{name}' not found"),
                    |arr, _| {
                        arr.manifest = manifest;
                        Ok(())
                    },
                )?;
            }
        }
        if let Some(snapshots) = effective_snapshots {
            snapshots.bump_structural(name);
        }
    }

    Ok(QueryResult {
        columns: vec!["segments_rewritten".to_string()],
        rows: vec![vec![nodedb_types::value::Value::Integer(rewritten as i64)]],
        rows_affected: rewritten as u64,
        command: None,
    })
}
