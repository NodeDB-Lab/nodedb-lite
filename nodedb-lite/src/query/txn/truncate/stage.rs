// SPDX-License-Identifier: Apache-2.0

//! `TRUNCATE` of one collection, inside or outside a transaction block.
//!
//! Outside a block the engine's own truncate runs and commits, and
//! `RESTART IDENTITY` restarts the sequences at once. Inside a block the
//! collection's candidate clears in place and the block keeps a marker.
//! The block's COMMIT applies both in its one batch.

use nodedb_sql::types::query::EngineType;
use nodedb_types::result::QueryResult;

#[cfg(feature = "columnar")]
use crate::engine::columnar::TruncateMode;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::{LiteError, TxnError};
use crate::query::engine::LiteQueryEngine;
use crate::query::truncate::{restart_identity_under, truncated};
use crate::storage::engine::StorageEngine;

use super::super::block::TxnBlock;
use super::engines;

/// One `TRUNCATE` target, as a plan names it.
pub(crate) struct TruncateTarget<'a> {
    pub(crate) collection: &'a str,
    pub(crate) engine: EngineType,
    /// How a columnar-family collection treats its history.
    #[cfg(feature = "columnar")]
    pub(crate) mode: TruncateMode,
    pub(crate) restart_identity: bool,
}

/// Truncate `target` under `permit`.
///
/// The block is the one `permit` admits, else the block of the statement
/// running on this task. A physical KV truncate carries no permit and finds
/// its block in task-local scope.
pub(crate) async fn truncate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    target: TruncateTarget<'_>,
) -> Result<QueryResult, LiteError> {
    let block = permit
        .and_then(|permit| engine.txn_blocks.block_for(permit))
        .or_else(super::super::scope::scoped_block);
    let Some(block) = block else {
        #[cfg(feature = "columnar")]
        let result = crate::query::truncate::truncate_engine_coordinated(
            engine,
            permit,
            target.collection,
            target.engine,
            target.mode,
        )
        .await?;
        #[cfg(not(feature = "columnar"))]
        let result = match target.engine {
            EngineType::DocumentSchemaless | EngineType::DocumentStrict => {
                crate::query::document_ops::writes::truncate_coordinated(
                    engine,
                    permit,
                    target.collection,
                )
                .await?
            }
            EngineType::KeyValue => {
                crate::query::kv_ops::sync_capture::truncate_recorded(
                    engine,
                    permit,
                    target.collection,
                )
                .await?
            }
            EngineType::Columnar | EngineType::Spatial | EngineType::Timeseries => {
                return Err(LiteError::EngineNotCompiled {
                    engine: "columnar",
                    feature: "columnar",
                });
            }
            EngineType::Array
            | EngineType::ContinuousAggregate
            | EngineType::StreamingMaterializedView => {
                return Err(TxnError::NotInTransactionBlock {
                    statement: format!("TRUNCATE of '{}'", target.collection),
                }
                .into());
            }
        };
        restart_identity_under(engine, permit, target.collection, target.restart_identity)?;
        return Ok(result);
    };
    stage(engine, permit, &block, target).await?;
    Ok(truncated())
}

/// Clear `target`'s candidate in `block` and record its marker.
async fn stage<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    block: &TxnBlock,
    target: TruncateTarget<'_>,
) -> Result<(), LiteError> {
    let TruncateTarget {
        collection,
        engine: engine_type,
        #[cfg(feature = "columnar")]
        mode,
        restart_identity,
    } = target;
    let mut marker = match engine_type {
        EngineType::DocumentSchemaless | EngineType::DocumentStrict => {
            if crate::query::document_ops::is_strict(engine, collection) {
                engines::strict(engine, permit, block, collection).await?
            } else {
                engines::schemaless(engine, permit, block, collection).await?
            }
        }
        EngineType::KeyValue => engines::kv(engine, permit, block, collection).await?,
        #[cfg(feature = "columnar")]
        EngineType::Columnar | EngineType::Spatial => {
            engines::columnar(engine, permit, block, collection, mode).await?
        }
        #[cfg(feature = "columnar")]
        EngineType::Timeseries => engines::timeseries(engine, permit, block, collection).await?,
        #[cfg(not(feature = "columnar"))]
        EngineType::Columnar | EngineType::Spatial | EngineType::Timeseries => {
            return Err(LiteError::EngineNotCompiled {
                engine: "columnar",
                feature: "columnar",
            });
        }
        EngineType::Array
        | EngineType::ContinuousAggregate
        | EngineType::StreamingMaterializedView => {
            return Err(TxnError::NotInTransactionBlock {
                statement: format!("TRUNCATE of '{collection}'"),
            }
            .into());
        }
    };
    marker.restart_identity = restart_identity;
    block.state()?.mark_truncated(collection, marker);
    Ok(())
}

/// Whether a truncate of the block on this task cleared the metric samples
/// of `collection`. A scan of the samples inside the block then reads none.
pub(crate) fn metric_truncated(collection: &str) -> Result<bool, LiteError> {
    let Some(block) = super::super::scope::scoped_block() else {
        return Ok(false);
    };
    Ok(block
        .state()?
        .truncates
        .get(collection)
        .is_some_and(|marker| marker.metric))
}
