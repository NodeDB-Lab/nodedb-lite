// SPDX-License-Identifier: Apache-2.0
//! Spatial write operations: Insert and Delete.
//!
//! A spatial write is a durable source write. Its source row, its outbound
//! sync entry and the incomplete checkpoint state commit in one batch. The
//! live R-tree takes the change only after that batch commits. Inside a
//! transaction block the change stages into the block and commits with the
//! block's COMMIT.

#[cfg(not(target_arch = "wasm32"))]
use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Surrogate;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::columnar::ColumnType;
use nodedb_types::geometry::SridGeometry;
use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::spatial::prepared::{PreparedSpatialMutation, SpatialHandles, SpatialStep};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::OwnedPreparedSource;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::durable_queue::PreparedQueueBatch;

/// One prepared outbound entry batch of a spatial write.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type SpatialQueue<S> = PreparedQueueBatch<S>;

/// Lite on wasm keeps no outbound queue, so no value of this type exists.
#[cfg(target_arch = "wasm32")]
pub(crate) type SpatialQueue<S> = (
    std::convert::Infallible,
    std::marker::PhantomData<fn() -> S>,
);

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// The handles a prepared spatial unit of this engine checks and changes.
    pub(crate) fn spatial_handles(&self) -> SpatialHandles {
        SpatialHandles {
            spatial: Arc::clone(&self.spatial),
            commits: Arc::clone(&self.fts_state.commits),
            crs: self.crs_context(),
        }
    }

    /// The outbound entries of `steps` in the spatial queues' shared order,
    /// for a source batch. Without sync, and on wasm, none.
    ///
    /// A step on a GEOMETRY column of a columnar or strict collection queues
    /// no entry. Its entry derives from the row, and Origin derives the
    /// R-tree entries of those columns from the rows it holds: a columnar
    /// row write and a document put each index the row's geometry, and a
    /// truncate clears them. Every other step queues one, in order.
    pub(crate) async fn spatial_outbound_batches(
        &self,
        steps: &[SpatialStep],
    ) -> Result<Vec<SpatialQueue<S>>, LiteError> {
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(queue) = &self.spatial_outbound
            && !steps.is_empty()
        {
            let synced = self.synced_spatial_steps(steps)?;
            if synced.is_empty() {
                return Ok(Vec::new());
            }
            return queue.prepare_steps(&synced).await;
        }
        // Lite on wasm keeps no spatial outbound queue.
        #[cfg(target_arch = "wasm32")]
        let _ = steps;
        Ok(Vec::new())
    }

    /// The steps of `steps` Origin receives as spatial changes, in order:
    /// every step but those on a GEOMETRY column of a columnar or strict
    /// collection.
    #[cfg(not(target_arch = "wasm32"))]
    fn synced_spatial_steps(&self, steps: &[SpatialStep]) -> Result<Vec<SpatialStep>, LiteError> {
        let mut derived: HashMap<&str, Vec<String>> = HashMap::new();
        let mut synced = Vec::with_capacity(steps.len());
        for step in steps {
            let collection = step.collection.as_str();
            if !derived.contains_key(collection) {
                let columns = match self.columnar.schema(collection)? {
                    Some(schema) => schema.columns,
                    None => self
                        .strict
                        .schema(collection)
                        .map(|schema| schema.columns)
                        .unwrap_or_default(),
                };
                let fields = columns
                    .into_iter()
                    .filter(|column| matches!(column.column_type, ColumnType::Geometry))
                    .map(|column| column.name)
                    .collect();
                derived.insert(collection, fields);
            }
            let from_row = derived
                .get(collection)
                .is_some_and(|fields| fields.contains(&step.field));
            if !from_row {
                synced.push(step.clone());
            }
        }
        Ok(synced)
    }
}

/// Apply `steps` as one durable spatial write under `permit`.
///
/// Inside a transaction block the steps stage into the block. Otherwise
/// the source rows, the outbound entries and the live R-tree change commit
/// as one unit. A refused step writes nothing and changes no index.
pub(crate) async fn write_spatial<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    steps: Vec<SpatialStep>,
) -> Result<(), LiteError> {
    if let Some(block) = engine.txn_blocks.block_for(permit) {
        let mut state = block.state()?;
        state.begin_write(engine, permit).await?;
        // The block's COMMIT checks the steps against the live R-trees.
        crate::engine::spatial::prepared::check_srids(&steps, &engine.crs_context())?;
        state.spatial.extend(steps);
        return Ok(());
    }
    engine.fts_state.commits.check_available()?;
    let ordinal = next_system_ordinal(permit.ordinal_admission());
    let mut mutation = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
    mutation.stage(steps.clone())?;
    let queues = engine.spatial_outbound_batches(&steps).await?;
    commit_spatial(engine, permit, mutation, queues).await
}

/// The prepared clear of one collection: its R-tree change and the
/// outbound deletes of its source rows, for one truncate batch.
pub(crate) struct PreparedClear<S: StorageEngine> {
    pub(crate) mutation: PreparedSpatialMutation,
    pub(crate) queues: Vec<SpatialQueue<S>>,
}

/// The prepared removal of every R-tree entry and every source row of
/// `collection`, for the batch of a truncate under `permit`. Each removed
/// source row Origin received as a spatial change queues its delete in the
/// same batch, as [`LiteQueryEngine::spatial_outbound_batches`] decides.
pub(crate) async fn prepare_clear<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
) -> Result<PreparedClear<S>, LiteError> {
    let ordinal = next_system_ordinal(permit.ordinal_admission());
    let mut mutation = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
    let removed = mutation.clear(engine.storage.as_ref(), collection).await?;
    let queues = engine.spatial_outbound_batches(&removed).await?;
    Ok(PreparedClear { mutation, queues })
}

/// Commit `mutation` and `queues` in one source batch under `permit`. The
/// live R-trees take the mutation once the batch commits.
pub(crate) async fn commit_spatial<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    mut mutation: PreparedSpatialMutation,
    queues: Vec<SpatialQueue<S>>,
) -> Result<(), LiteError> {
    if mutation.is_empty() && queues.is_empty() {
        return Ok(());
    }
    let writes = mutation.take_writes()?;
    // Lite on wasm keeps no spatial outbound queue.
    #[cfg(target_arch = "wasm32")]
    drop(queues);
    OwnedPreparedSource {
        storage: Arc::clone(&engine.storage),
        registry: Arc::clone(&engine.fts_state.commits),
        writes,
        publication: mutation,
        #[cfg(not(target_arch = "wasm32"))]
        queues,
        guards: Vec::new(),
    }
    .execute_admitted(permit)
    .await
}

/// `SpatialOp::Insert` — index a geometry for a document surrogate.
///
/// The surrogate is used as the stable doc ID string, matching the
/// hex-encoded key that Origin uses so that cross-engine prefilter
/// bitmap intersects work without translation.
///
/// Fails with `MixedSrid` when the field's index holds another SRID, and
/// with `DataException` for an undefined SRID. A refused insert writes
/// nothing.
pub(crate) async fn spatial_insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    field: &str,
    surrogate: Surrogate,
    geometry: &SridGeometry,
) -> Result<QueryResult, LiteError> {
    let doc_id = surrogate.0.to_string();
    let step = SpatialStep::put(collection, field, &doc_id, geometry.clone());
    write_spatial(engine, permit, vec![step]).await?;
    Ok(written(1))
}

/// `SpatialOp::Delete` — remove a document's geometry from the R-tree index.
pub(crate) async fn spatial_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    field: &str,
    surrogate: Option<Surrogate>,
) -> Result<QueryResult, LiteError> {
    // No surrogate means no row to remove.
    let Some(surrogate) = surrogate else {
        return Ok(written(0));
    };
    let doc_id = surrogate.0.to_string();
    let step = SpatialStep::remove(collection, field, &doc_id);
    write_spatial(engine, permit, vec![step]).await?;
    Ok(written(1))
}

fn written(rows_affected: u64) -> QueryResult {
    QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected,
        command: None,
    }
}

#[cfg(test)]
#[path = "writes_tests.rs"]
mod tests;
