// SPDX-License-Identifier: Apache-2.0

//! The parts of a block's COMMIT its truncate markers add.
//!
//! Before the batch:
//! - the text checkpoint is marked incomplete in the batch, as a
//!   single-statement truncate marks it;
//! - the metric samples of each marked timeseries collection clear in a
//!   candidate that joins the batch;
//! - every spatial source row of each cleared collection leaves in the
//!   batch, which marks the spatial checkpoint incomplete;
//! - every sparse source row and checkpoint blob of each cleared
//!   collection leaves in the batch. The sparse clear prepares before the
//!   block's derived changes, so their blobs keep no earlier entry;
//! - one publication clears the marked overlays. Every publication of the
//!   batch publishes before its derived changes, so the block's own text
//!   for rows it wrote after the truncate lands on the cleared index. Each
//!   cleared text ends at the block's stamp and lives until the purge.
//!
//! After the batch is durable, the retired columnar segments lose their
//! bytes and each `RESTART IDENTITY` sequence restarts.

use std::collections::BTreeMap;
use std::sync::Arc;
#[cfg(feature = "spatial")]
use std::sync::Mutex;

use tokio::sync::OwnedMutexGuard;

#[cfg(all(feature = "fts", any(feature = "spatial", feature = "fts")))]
use crate::engine::fts::FtsState;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::TextStamp;
use crate::engine::sparse_vector::clear::PreparedSparseClear;
#[cfg(feature = "spatial")]
use crate::engine::spatial::SpatialIndexManager;
#[cfg(feature = "spatial")]
use crate::engine::spatial::prepared::{SpatialStep, removals};
#[cfg(feature = "columnar")]
use crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation;
use crate::error::LiteError;
#[cfg(any(feature = "fts", feature = "spatial"))]
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::OwnedSourceCommit;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
#[cfg(any(feature = "fts", feature = "spatial"))]
use crate::storage::publish_hook::CommitId;
#[cfg(any(feature = "fts", feature = "spatial"))]
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::AnyPublication;
#[cfg(any(feature = "fts", feature = "spatial"))]
use crate::storage::source_commit::PreparedSourcePublication;

use super::marker::{Overlays, TruncateMarker};

/// The segments one truncated columnar candidate retired, with the lease
/// that keeps a new segment from taking their ids until their bytes go.
pub(crate) struct Retired {
    pub(crate) collection: String,
    pub(crate) segments: Vec<u32>,
    pub(crate) lease: Arc<OwnedMutexGuard<()>>,
}

/// The sparse clear of every collection `truncates` truncates, a KV
/// collection included. `None` when the block truncates none.
pub(crate) async fn prepare_sparse_clear<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    truncates: &BTreeMap<String, TruncateMarker>,
) -> Result<Option<PreparedSparseClear>, LiteError> {
    let cleared: Vec<&str> = truncates.keys().map(String::as_str).collect();
    if cleared.is_empty() {
        return Ok(None);
    }
    PreparedSparseClear::prepare(&engine.sparse_state, engine.storage.as_ref(), &cleared)
        .await
        .map(Some)
}

/// Join the batch parts of `truncates` and `sparse`, the clear
/// [`prepare_sparse_clear`] prepared for them, to `merged`. Each cleared
/// text ends at `stamp`.
///
/// Returns a removal step for each spatial source row the batch removes.
/// The caller queues their deletes for Origin in the same batch, in one
/// order with the block's spatial writes.
#[cfg(feature = "spatial")]
pub(crate) type PrepareRemoved = Vec<SpatialStep>;
#[cfg(not(feature = "spatial"))]
pub(crate) type PrepareRemoved = ();

pub(crate) async fn prepare<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    merged: &mut OwnedSourceCommit<S, Vec<AnyPublication>>,
    truncates: &BTreeMap<String, TruncateMarker>,
    #[cfg(feature = "fts")] stamp: TextStamp,
    sparse: Option<PreparedSparseClear>,
) -> Result<PrepareRemoved, LiteError> {
    #[cfg(feature = "spatial")]
    let mut removed = Vec::new();
    #[cfg(not(feature = "spatial"))]
    let removed = ();
    if let Some(mut sparse) = sparse {
        merged.writes.extend(sparse.take_writes());
        merged
            .publication
            .get_or_insert_with(Vec::new)
            .push(AnyPublication::new(sparse));
    }
    if truncates.is_empty() {
        return Ok(removed);
    }
    #[cfg(feature = "fts")]
    merged
        .writes
        .push(crate::engine::fts::checkpoint::checkpoint_incomplete_op()?);
    #[cfg(feature = "columnar")]
    {
        let metric: Vec<&String> = truncates
            .iter()
            .filter(|(_, marker)| marker.metric)
            .map(|(collection, _)| collection)
            .collect();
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
            merged
                .publication
                .get_or_insert_with(Vec::new)
                .push(AnyPublication::new(native));
        }
    }
    #[cfg(not(feature = "columnar"))]
    let _ = engine;
    let clears: Vec<(String, Overlays)> = truncates
        .iter()
        .filter(|(_, marker)| marker.overlays != Overlays::None)
        .map(|(collection, marker)| (collection.clone(), marker.overlays))
        .collect();
    #[cfg(any(feature = "spatial", feature = "fts"))]
    if !clears.is_empty() {
        // Every spatial source row of a cleared collection leaves in the batch.
        #[cfg(feature = "spatial")]
        {
            for (collection, _) in &clears {
                let deletes = crate::engine::spatial::source::collection_deletes(
                    engine.storage.as_ref(),
                    collection,
                )
                .await?;
                removed.extend(removals(&deletes));
                merged.writes.extend(deletes);
            }
            merged
                .writes
                .push(crate::engine::spatial::trust::incomplete_op()?);
        }
        #[cfg(feature = "fts")]
        {
            let mut manager = engine.fts_state.manager.lock_or_recover();
            for (collection, overlays) in &clears {
                if *overlays == Overlays::SpatialAndText {
                    manager.begin_clear(collection);
                }
            }
        }
        merged
            .publication
            .get_or_insert_with(Vec::new)
            .push(AnyPublication::new(OverlayClear {
                #[cfg(feature = "spatial")]
                spatial: Arc::clone(&engine.spatial),
                #[cfg(feature = "fts")]
                fts: Arc::clone(&engine.fts_state),
                clears,
                #[cfg(feature = "fts")]
                stamp,
            }));
    }
    #[cfg(not(any(feature = "spatial", feature = "fts")))]
    drop(clears);
    Ok(removed)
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
    #[cfg(feature = "columnar")]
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
    #[cfg(not(feature = "columnar"))]
    drop(retired);
    Ok(())
}

/// The publication that clears the overlays of every truncated collection.
/// The R-tree clear queues no delete: the batch queued one for each
/// removed source row.
#[cfg(any(feature = "spatial", feature = "fts"))]
struct OverlayClear {
    #[cfg(feature = "spatial")]
    spatial: Arc<Mutex<SpatialIndexManager>>,
    #[cfg(feature = "fts")]
    fts: Arc<FtsState>,
    clears: Vec<(String, Overlays)>,
    /// The stamp each cleared text ends at.
    #[cfg(feature = "fts")]
    stamp: TextStamp,
}

#[cfg(any(feature = "spatial", feature = "fts"))]
impl Drop for OverlayClear {
    fn drop(&mut self) {
        #[cfg(feature = "fts")]
        {
            let mut manager = self.fts.manager.lock_or_recover();
            for (collection, overlays) in &self.clears {
                if *overlays == Overlays::SpatialAndText {
                    manager.end_clear(collection);
                }
            }
        }
    }
}

#[cfg(any(feature = "spatial", feature = "fts"))]
impl PreparedSourcePublication for OverlayClear {
    /// The cleared trees drop after the gate. A text release error fences after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let Self {
            #[cfg(feature = "spatial")]
            spatial,
            #[cfg(feature = "fts")]
            fts,
            clears,
            #[cfg(feature = "fts")]
            stamp,
        } = &self;
        let mut notes = PublishNotes::new();
        #[cfg(feature = "spatial")]
        {
            let mut spatial = spatial.lock_or_recover();
            for (collection, _) in clears {
                notes.defer_drop(spatial.clear_collection(collection));
            }
        }
        #[cfg(not(feature = "fts"))]
        {
            let _ = clears;
            notes
        }
        #[cfg(feature = "fts")]
        {
            let text: Vec<&String> = clears
                .iter()
                .filter(|(_, overlays)| *overlays == Overlays::SpatialAndText)
                .map(|(collection, _)| collection)
                .collect();
            if text.is_empty() {
                return notes;
            }
            let mut manager = fts.manager.lock_or_recover();
            // Each collection's text ends even when an earlier one fails.
            let mut released: Result<(), LiteError> = Ok(());
            for collection in text {
                let cleared = manager
                    .end_collection_text(collection, *stamp)
                    .and_then(|()| {
                        if manager.is_suspended(collection) {
                            manager.drop_collection(collection)?;
                            manager.ensure_declaration_indices()?;
                        }
                        Ok(())
                    });
                released = released.and(cleared);
            }
            // The batch is durable and marked the text checkpoint incomplete, so
            // a reopen rebuilds the index. The live index must not serve meanwhile.
            drop(manager);
            if let Err(error) = released {
                let fts = Arc::clone(fts);
                notes.after_gate(move || {
                    fts.commits.fence(format!(
                        "a committed TRUNCATE could not clear or restore its text indexes: {error}"
                    ));
                });
            }
            notes
        }
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
