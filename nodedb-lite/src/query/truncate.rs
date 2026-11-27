// SPDX-License-Identifier: Apache-2.0

//! `TRUNCATE` shared by the SQL visitor and the physical-plan adapters.
//!
//! One engine-level clear per engine lives in its `*_ops` module. This
//! module holds the pieces every entry point shares: the bare `TRUNCATE`
//! result, the `RESTART IDENTITY` sequence reset, and the dispatch from a
//! planner `EngineType` to the engine clear.

use nodedb_sql::types::query::EngineType;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::{columnar_ops, document_ops, kv_ops, timeseries_ops};
use crate::storage::engine::StorageEngine;

/// The result every `TRUNCATE` answers with. A SQL `TRUNCATE` reports no
/// row count: Postgres tags it bare, so `rows_affected` stays zero.
pub(crate) fn truncated() -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: 0,
        command: Some("TRUNCATE".into()),
    }
}

/// Apply `RESTART IDENTITY` for a truncate under `permit`: every sequence
/// named `<collection>_<field>_seq` restarts at its start value. A no-op
/// when `restart` is false.
///
/// Inside a transaction block the restart waits for the block's COMMIT, as
/// Origin's does. A ROLLBACK then leaves every sequence where it was.
pub(crate) fn restart_identity_under<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    restart: bool,
) -> Result<(), LiteError> {
    if !restart {
        return Ok(());
    }
    if let Some(block) = permit.and_then(|permit| engine.txn_blocks.block_for(permit)) {
        block.state()?.mark_truncated(
            collection,
            crate::query::txn::truncate::marker::TruncateMarker {
                restart_identity: true,
                ..Default::default()
            },
        );
        return Ok(());
    }
    engine.sequences.restart_collection_sequences(collection);
    Ok(())
}

/// Empty every R-tree entry `collection` owns. Each removed entry is staged
/// as a delete on the spatial outbound queue, the path `SpatialOp::Delete`
/// takes, so Origin drops the same entries.
pub(crate) fn clear_spatial<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<(), LiteError> {
    let mut spatial = engine.spatial.lock().map_err(|_| LiteError::LockPoisoned)?;
    clear_spatial_in(
        &mut spatial,
        #[cfg(not(target_arch = "wasm32"))]
        engine.spatial_outbound.as_deref(),
        collection,
    );
    Ok(())
}

/// [`clear_spatial`] over a held spatial index and its outbound queue.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn clear_spatial_in<S: StorageEngine>(
    spatial: &mut crate::engine::spatial::SpatialIndexManager,
    outbound: Option<&crate::sync::SpatialOutbound<S>>,
    collection: &str,
) {
    let removed = spatial.truncate_collection(collection);
    if let Some(q) = outbound {
        for (field, doc_id) in &removed {
            q.stage_delete(collection, field, doc_id);
        }
    }
}

/// [`clear_spatial`] over a held spatial index. Wasm keeps no outbound queue.
#[cfg(target_arch = "wasm32")]
pub(crate) fn clear_spatial_in(
    spatial: &mut crate::engine::spatial::SpatialIndexManager,
    collection: &str,
) {
    drop(spatial.truncate_collection(collection));
}

/// The message the planner refuses `TRUNCATE` on an array with. Reached
/// only when a plan names the array engine directly.
const ARRAY_REFUSAL: &str = "TRUNCATE is not supported on the array engine: \
     use DROP ARRAY <name> to remove the array, or \
     DELETE FROM ARRAY <name> WHERE COORDS IN (...) to remove cells";

/// Clear `collection` through the engine `engine_type` names, outside any
/// transaction block. `mode` applies to a columnar or spatial collection.
/// Exhaustive over `EngineType`: a new engine is a compile error here.
pub(crate) async fn truncate_engine_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    engine_type: EngineType,
    mode: crate::engine::columnar::TruncateMode,
) -> Result<QueryResult, LiteError> {
    match engine_type {
        EngineType::DocumentSchemaless | EngineType::DocumentStrict => {
            document_ops::writes::truncate_coordinated(engine, permit, collection).await
        }
        // Records a delete of every key for the sync push to Origin.
        EngineType::KeyValue => kv_ops::sync_capture::truncate_recorded(engine, collection).await,
        // Lite keeps spatial rows in the columnar engine under the spatial
        // profile; the columnar clear also empties the R-tree entries.
        EngineType::Columnar | EngineType::Spatial => {
            columnar_ops::writes::truncate_coordinated(engine, permit, collection, mode).await
        }
        EngineType::Timeseries => {
            timeseries_ops::truncate::truncate_coordinated(engine, permit, collection).await
        }
        EngineType::Array => Err(LiteError::Unsupported {
            detail: ARRAY_REFUSAL.into(),
        }),
        EngineType::ContinuousAggregate => Err(
            crate::query::engine_read::continuous_aggregate_refusal("TRUNCATE"),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::engine::test_engine;
    use crate::sequence::LiteSequenceDef;

    fn seq(name: &str) -> LiteSequenceDef {
        LiteSequenceDef {
            name: name.to_string(),
            start_value: 10,
            increment: 1,
            min_value: 1,
            max_value: i64::MAX,
            cycle: false,
        }
    }

    #[test]
    fn truncated_is_the_bare_tag() {
        let r = truncated();
        assert_eq!(r.rows_affected, 0);
        assert_eq!(r.command.as_deref(), Some("TRUNCATE"));
        assert!(r.columns.is_empty() && r.rows.is_empty());
    }

    #[tokio::test]
    async fn restart_identity_is_gated_on_the_flag() {
        let engine = test_engine().await;
        engine.sequences.register(seq("t_id_seq"));
        engine.sequences.nextval("t_id_seq").expect("nextval");
        engine.sequences.nextval("t_id_seq").expect("nextval");

        restart_identity_under(&engine, None, "t", false).expect("no restart");
        assert_eq!(engine.sequences.nextval("t_id_seq").expect("nextval"), 12);

        restart_identity_under(&engine, None, "t", true).expect("restart");
        assert_eq!(engine.sequences.nextval("t_id_seq").expect("nextval"), 10);
    }

    #[tokio::test]
    async fn array_engine_is_refused_naming_drop_array() {
        let engine = test_engine().await;
        let err = truncate_engine_coordinated(
            &engine,
            None,
            "grid",
            EngineType::Array,
            crate::engine::columnar::TruncateMode::Now,
        )
        .await
        .expect_err("array truncate is refused");
        assert!(err.to_string().contains("DROP ARRAY"), "{err}");
    }
}
