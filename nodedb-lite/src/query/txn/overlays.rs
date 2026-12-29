// SPDX-License-Identifier: Apache-2.0

//! The truncates, edge writes and spatial writes a block's COMMIT joins to
//! its one storage batch.

use std::collections::BTreeMap;

use crate::engine::sparse_vector::clear::PreparedSparseClear;
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::{PreparedSpatialMutation, SpatialStep};
use crate::error::LiteError;
#[cfg(feature = "spatial")]
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
#[cfg(feature = "spatial")]
use crate::storage::source_commit::AnyPublication;

use super::commit::Assembly;
#[cfg(feature = "graph")]
use super::graph::{GraphCommit, StagedGraph};
#[cfg(feature = "spatial")]
use super::truncate::marker::Overlays;
use super::truncate::marker::TruncateMarker;

/// The block's truncates and overlay writes.
pub(super) struct OverlayParts<'a> {
    /// The ordinal of the block's history write.
    pub(super) ordinal: i64,
    pub(super) truncates: &'a BTreeMap<String, TruncateMarker>,
    /// The sparse clear of each truncated collection.
    pub(super) sparse_clear: Option<PreparedSparseClear>,
    #[cfg(feature = "graph")]
    pub(super) graph: StagedGraph,
    #[cfg(feature = "spatial")]
    pub(super) spatial: Vec<SpatialStep>,
}

/// Join the block's truncates, then its edge writes, then its spatial
/// writes to `block`. The spatial part publishes after the truncates clear
/// their R-trees.
pub(super) async fn join_overlays<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &mut Assembly<S>,
    overlays: OverlayParts<'_>,
) -> Result<(), LiteError> {
    let OverlayParts {
        ordinal,
        truncates,
        sparse_clear,
        #[cfg(feature = "graph")]
        graph,
        #[cfg(feature = "spatial")]
        spatial,
    } = overlays;
    #[cfg(feature = "spatial")]
    let mut removed = Vec::new();
    #[cfg(not(feature = "spatial"))]
    let _ = ordinal;
    if !truncates.is_empty() {
        // A truncate stores no text history, so its ended text lives until the purge.
        #[cfg(feature = "fts")]
        let stamp = crate::engine::fts::manager::TextStamp::transient(ordinal);
        #[cfg(feature = "spatial")]
        {
            removed = super::truncate::commit::prepare(
                engine,
                &mut block.merged,
                truncates,
                #[cfg(feature = "fts")]
                stamp,
                sparse_clear,
            )
            .await?;
        }
        #[cfg(not(feature = "spatial"))]
        {
            super::truncate::commit::prepare(
                engine,
                &mut block.merged,
                truncates,
                #[cfg(feature = "fts")]
                stamp,
                sparse_clear,
            )
            .await?;
        }
        block.changed = true;
    }
    #[cfg(feature = "graph")]
    if !graph.is_empty() {
        // The live CSR takes the block's edge writes once the batch commits.
        let GraphCommit { writes, steps } = graph.prepare_commit(engine).await?;
        block.merged.writes.extend(writes);
        block.merged.chain_finalizer(steps);
        block.changed = true;
    }
    #[cfg(feature = "spatial")]
    if !spatial.is_empty() || !removed.is_empty() {
        // The live R-trees take the block's spatial writes once the batch
        // commits, after the truncates of the block clear theirs.
        let cleared: Vec<&str> = truncates
            .iter()
            .filter(|(_, marker)| marker.overlays != Overlays::None)
            .map(|(collection, _)| collection.as_str())
            .collect();
        let staged = StagedSpatial {
            ordinal,
            cleared: &cleared,
            removed,
            steps: spatial,
        };
        stage_spatial(engine, &mut block.merged, staged).await?;
        block.changed = true;
    }
    Ok(())
}

/// The spatial writes a block stages for its COMMIT.
#[cfg(feature = "spatial")]
struct StagedSpatial<'a> {
    /// The ordinal every step stamps.
    ordinal: i64,
    /// The collections the block's truncates clear before the steps apply.
    cleared: &'a [&'a str],
    /// A removal for each source row the block's truncates remove.
    removed: Vec<SpatialStep>,
    steps: Vec<SpatialStep>,
}

/// Check the block's spatial writes against the live R-trees, after the
/// block's truncates clear theirs, and join them to `merged`.
///
/// The outbound entries of the truncates' removals and of the writes join
/// in one order. An entry a columnar or strict row derives queues none, as
/// [`LiteQueryEngine::spatial_outbound_batches`] decides.
#[cfg(feature = "spatial")]
async fn stage_spatial<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    merged: &mut OwnedSourceCommit<S, Vec<AnyPublication>>,
    staged: StagedSpatial<'_>,
) -> Result<(), LiteError> {
    let StagedSpatial {
        ordinal,
        cleared,
        mut removed,
        steps,
    } = staged;
    let mut mutation = PreparedSpatialMutation::new(engine.spatial_handles(), ordinal);
    for collection in cleared {
        mutation.cleared_before(collection);
    }
    removed.extend(steps.iter().cloned());
    mutation.stage(steps)?;
    merged.writes.extend(mutation.take_writes()?);
    let queues = engine.spatial_outbound_batches(&removed).await?;
    #[cfg(not(target_arch = "wasm32"))]
    merged.native_queues.extend(
        queues
            .into_iter()
            .map(crate::storage::prepared_outbound::PreparedOutboundBatch::Native),
    );
    // Lite on wasm keeps no spatial outbound queue.
    #[cfg(target_arch = "wasm32")]
    drop(queues);
    merged.chain_finalizer(Box::new(mutation));
    Ok(())
}
