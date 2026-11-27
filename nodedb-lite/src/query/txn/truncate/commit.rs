// SPDX-License-Identifier: Apache-2.0

//! The parts of a block's COMMIT its truncate markers add.
//!
//! Before the batch:
//! - the text checkpoint is marked incomplete in the batch, as a
//!   single-statement truncate marks it;
//! - the metric samples of each marked timeseries collection clear in a
//!   candidate that joins the batch;
//! - one publication clears the marked overlays. Every publication of the
//!   batch publishes before its derived changes, so the block's own text
//!   for rows it wrote after the truncate lands on the cleared index. Each
//!   cleared text ends at the block's stamp and lives until the purge.
//!
//! After the batch is durable, the retired columnar segments lose their
//! bytes and each `RESTART IDENTITY` sequence restarts.

use std::collections::BTreeMap;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex};

use tokio::sync::OwnedMutexGuard;

use crate::engine::fts::FtsState;
use crate::engine::fts::manager::TextStamp;
use crate::engine::spatial::SpatialIndexManager;
use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::source_commit::{AnyPublication, PreparedSourcePublication};

use super::marker::{Overlays, TruncateMarker};

/// The segments one truncated columnar candidate retired, with the lease
/// that keeps a new segment from taking their ids until their bytes go.
pub(crate) struct Retired {
    pub(crate) collection: String,
    pub(crate) segments: Vec<u32>,
    pub(crate) lease: Arc<OwnedMutexGuard<()>>,
}

/// Join the batch parts of `truncates` to `merged`. Each cleared text ends at `stamp`.
pub(crate) async fn prepare<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    merged: &mut OwnedSourceCommit<S, Vec<AnyPublication>>,
    truncates: &BTreeMap<String, TruncateMarker>,
    stamp: TextStamp,
) -> Result<(), LiteError> {
    if truncates.is_empty() {
        return Ok(());
    }
    merged
        .writes
        .push(crate::engine::fts::checkpoint::checkpoint_incomplete_op()?);
    let metric: Vec<&String> = truncates
        .iter()
        .filter(|(_, marker)| marker.metric)
        .map(|(collection, _)| collection)
        .collect();
    let publications = merged.publication.get_or_insert_with(Vec::new);
    if !metric.is_empty() {
        let mut native = PreparedTimeseriesMutation::prepare(
            Arc::clone(&engine.timeseries),
            &engine.fts_state.commits,
        )
        .await?;
        for collection in metric {
            native.candidate.truncate_collection(collection);
        }
        merged
            .writes
            .extend(native.source_writes(Arc::clone(&engine.governor))?);
        publications.push(AnyPublication::new(native));
    }
    let clears: Vec<(String, Overlays)> = truncates
        .iter()
        .filter(|(_, marker)| marker.overlays != Overlays::None)
        .map(|(collection, marker)| (collection.clone(), marker.overlays))
        .collect();
    if !clears.is_empty() {
        publications.push(AnyPublication::new(OverlayClear {
            spatial: Arc::clone(&engine.spatial),
            #[cfg(not(target_arch = "wasm32"))]
            outbound: engine.spatial_outbound.clone(),
            fts: Arc::clone(&engine.fts_state),
            clears,
            stamp,
            storage: PhantomData::<fn() -> S>,
        }));
    }
    Ok(())
}

/// Apply the effects of `truncates` that follow a durable batch.
pub(crate) async fn finish<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    truncates: &BTreeMap<String, TruncateMarker>,
    retired: Vec<Retired>,
) -> Result<(), LiteError> {
    for (collection, marker) in truncates {
        if marker.restart_identity {
            engine.sequences.restart_collection_sequences(collection);
        }
    }
    for Retired {
        collection,
        segments,
        lease,
    } in retired
    {
        engine
            .columnar
            .retire_truncated_segments(&collection, &segments)
            .await?;
        drop(lease);
    }
    Ok(())
}

/// The publication that clears the overlays of every truncated collection.
struct OverlayClear<S: StorageEngine> {
    spatial: Arc<Mutex<SpatialIndexManager>>,
    #[cfg(not(target_arch = "wasm32"))]
    outbound: Option<Arc<crate::sync::SpatialOutbound<S>>>,
    fts: Arc<FtsState>,
    clears: Vec<(String, Overlays)>,
    /// The stamp each cleared text ends at.
    stamp: TextStamp,
    /// The storage engine of the outbound queue, named on every target.
    storage: PhantomData<fn() -> S>,
}

impl<S: StorageEngine> PreparedSourcePublication for OverlayClear<S> {
    fn publish(self) {
        let Self {
            spatial,
            #[cfg(not(target_arch = "wasm32"))]
            outbound,
            fts,
            clears,
            stamp,
            storage: _,
        } = self;
        {
            let mut spatial = spatial.lock_or_recover();
            for (collection, _) in &clears {
                crate::query::truncate::clear_spatial_in(
                    &mut spatial,
                    #[cfg(not(target_arch = "wasm32"))]
                    outbound.as_deref(),
                    collection,
                );
            }
        }
        let text: Vec<&String> = clears
            .iter()
            .filter(|(_, overlays)| *overlays == Overlays::SpatialAndText)
            .map(|(collection, _)| collection)
            .collect();
        if text.is_empty() {
            return;
        }
        let mut manager = fts.manager.lock_or_recover();
        // Each collection's text ends even when an earlier one fails.
        let mut released: Result<(), LiteError> = Ok(());
        for collection in text {
            let cleared = manager.end_collection_text(collection, stamp);
            released = released.and(cleared);
        }
        // The batch is durable and marked the text checkpoint incomplete, so
        // a reopen rebuilds the index. The live index must not serve meanwhile.
        if let Err(error) = released {
            drop(manager);
            fts.commits.fence(format!(
                "a committed TRUNCATE could not clear or restore its text indexes: {error}"
            ));
        }
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
