// SPDX-License-Identifier: Apache-2.0

//! Columnar engine state and collection metadata.

use crate::storage::engine::StorageEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::columnar::ColumnarOutbound;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::timeseries::TimeseriesOutbound;
use nodedb_columnar::mutation::MutationEngine;
use nodedb_mem::ScopedMemory;
use nodedb_types::columnar::ColumnarProfile;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use crate::nodedb::LockExt;

/// Per-collection segment metadata.
#[derive(
    Debug,
    Clone,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub(in crate::engine::columnar) struct SegmentMeta {
    /// The segment id the mutation engine names the segment's rows by.
    pub(in crate::engine::columnar) segment_id: u32,
    /// The storage id of the segment bytes. A compaction writes its output
    /// under a fresh blob id, so one batch switches the segment list and the
    /// engine state to the new bytes together.
    pub(in crate::engine::columnar) blob_id: u32,
    /// The schema that produced this blob.
    pub(in crate::engine::columnar) written_schema: nodedb_types::columnar::ColumnarSchema,
    /// Rows the segment holds: open rows and ended rows kept as history.
    pub(in crate::engine::columnar) row_count: u64,
}

/// The persisted segment list of a collection.
#[derive(Debug, Clone, Default, zerompk::ToMessagePack, zerompk::FromMessagePack)]
pub(in crate::engine::columnar) struct SegmentList {
    pub(in crate::engine::columnar) segments: Vec<SegmentMeta>,
    /// The next unused blob id.
    pub(in crate::engine::columnar) next_blob_id: u32,
}

/// Per-collection state, immutable once published inside `Arc<CollectionState>`.
///
/// `mutation` holds every row version: each row's `sys_from` ordinal, the
/// `sys_to` of each ended row, and each key's chain of ended versions. A
/// version purge removes ended rows below its horizon.
pub(crate) struct CollectionState {
    pub(in crate::engine::columnar) mutation: MutationEngine,
    pub(super) profile: ColumnarProfile,
    /// Whether this collection has bitemporal system-time tracking. A
    /// bitemporal collection keeps history for its audit window. Any other
    /// collection purges history at the current ordinal.
    pub(super) bitemporal: bool,
    /// Ordered list of flushed segments.
    pub(in crate::engine::columnar) segments: Vec<SegmentMeta>,
    /// The next unused blob id. Blob ids never repeat within a collection.
    pub(in crate::engine::columnar) next_blob_id: u32,
    /// Whether `mutation` changed since its state was last persisted.
    pub(in crate::engine::columnar) dirty: AtomicBool,
    /// Counts every change to the memtable's rows or columns. A flush
    /// installs its segment only while the count still matches its plan.
    pub(in crate::engine::columnar) memtable_epoch: u64,
}

impl CollectionState {
    /// Record a change to the memtable's rows or columns. The state is
    /// dirty after it.
    pub(in crate::engine::columnar) fn memtable_changed(&mut self) {
        self.memtable_epoch = self.memtable_epoch.wrapping_add(1);
        *self.dirty.get_mut() = true;
    }

    pub(in crate::engine::columnar) fn is_dirty(&self) -> bool {
        self.dirty.load(Ordering::Acquire)
    }

    pub(in crate::engine::columnar) fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::Release);
    }

    pub(in crate::engine::columnar) fn clear_dirty(&self) {
        self.dirty.store(false, Ordering::Release);
    }

    /// Build a private mutable copy of this state for candidate preparation or tests.
    pub(in crate::engine::columnar) fn try_clone(
        &self,
        dirty: bool,
    ) -> Result<Self, crate::error::LiteError> {
        let snapshot = self
            .mutation
            .export_snapshot(&[], &[])
            .map_err(super::segments::columnar_err_to_lite)?;
        let (mut mutation, _, _) = MutationEngine::from_snapshot(snapshot)
            .map_err(super::segments::columnar_err_to_lite)?;
        mutation
            .memtable_mut()
            .set_flush_threshold(self.mutation.memtable().flush_threshold());
        Ok(Self {
            mutation,
            profile: self.profile.clone(),
            bitemporal: self.bitemporal,
            segments: self.segments.clone(),
            next_blob_id: self.next_blob_id,
            dirty: AtomicBool::new(dirty),
            memtable_epoch: self.memtable_epoch,
        })
    }

    /// Take the next unused blob id.
    pub(in crate::engine::columnar) fn take_blob_id(
        &mut self,
        collection: &str,
    ) -> Result<u32, crate::error::LiteError> {
        let id = self.next_blob_id;
        self.next_blob_id = id
            .checked_add(1)
            .ok_or_else(|| crate::error::LiteError::Storage {
                detail: format!("columnar collection '{collection}' ran out of blob ids"),
            })?;
        Ok(id)
    }

    /// The segment-format profile tag of the collection's profile.
    pub(in crate::engine::columnar) fn profile_tag(&self) -> u8 {
        match &self.profile {
            ColumnarProfile::Plain => 0,
            ColumnarProfile::Timeseries { .. } => 1,
            ColumnarProfile::Spatial { .. } => 2,
        }
    }

    /// Whether the collection keeps bitemporal system-time history.
    pub(in crate::engine::columnar) fn is_bitemporal(&self) -> bool {
        self.bitemporal
    }

    /// The ordinal below which maintenance purges the collection's history.
    ///
    /// A collection that is not bitemporal keeps no history: it purges at
    /// `snapshot_horizon`, the store's snapshot horizon. A bitemporal
    /// collection keeps its whole history, as Origin keeps it for a
    /// collection with no audit window. Lite has no audit window on a
    /// columnar collection, so `None`.
    pub(in crate::engine::columnar) fn purge_horizon(&self, snapshot_horizon: i64) -> Option<i64> {
        (!self.bitemporal).then_some(snapshot_horizon)
    }

    /// The live segment list, for persistence.
    pub(in crate::engine::columnar) fn segment_list(&self) -> SegmentList {
        SegmentList {
            segments: self.segments.clone(),
            next_blob_id: self.next_blob_id,
        }
    }
}

/// Serialization gate and CoW publication slot for one columnar collection.
pub(crate) struct CollectionSlot {
    pub(super) preparation: Arc<tokio::sync::Mutex<()>>,
    pub(super) state: Mutex<Arc<CollectionState>>,
}

impl CollectionSlot {
    pub(in crate::engine::columnar) fn new(state: CollectionState) -> Self {
        Self {
            preparation: Arc::new(tokio::sync::Mutex::new(())),
            state: Mutex::new(Arc::new(state)),
        }
    }

    /// Clone the currently published `Arc<CollectionState>` without blocking writes.
    pub(crate) fn snapshot(&self) -> Arc<CollectionState> {
        Arc::clone(&*self.state.lock_or_recover())
    }
}

pub(crate) type CollectionMap = HashMap<String, Arc<CollectionSlot>>;

/// Manages all columnar collections for a NodeDbLite instance.
pub struct ColumnarEngine<S: StorageEngine> {
    pub(in crate::engine::columnar) storage: Arc<S>,
    pub(super) collections: Arc<RwLock<CollectionMap>>,
    pub(super) catalog_preparation: Arc<tokio::sync::Mutex<()>>,
    pub(super) commits: Arc<crate::engine::fts::critical::CriticalCommits>,
    /// Optional outbound queue for plain columnar insert sync.
    /// `None` when sync is disabled or not yet configured.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) outbound: Option<Arc<ColumnarOutbound<S>>>,
    /// Optional outbound queue for timeseries-profile insert sync.
    ///
    /// Timeseries collections must use `TimeseriesPush` frames on Origin
    /// (the columnar `MutationEngine` and the timeseries engine are separate
    /// storage paths on Origin).  When this queue is present, inserts into
    /// collections with `ColumnarProfile::Timeseries` are enqueued here
    /// instead of `outbound`.
    #[cfg(not(target_arch = "wasm32"))]
    pub(super) timeseries_outbound: Option<Arc<TimeseriesOutbound<S>>>,
    /// Governor handle bound to the columnar engine budget. Cloned into every
    /// `SegmentWriter` this engine creates.
    pub(super) memory: ScopedMemory,
}

impl<S: StorageEngine> ColumnarEngine<S> {
    /// Shared map handle for wiring snapshot capture.
    pub(crate) fn collections_handle(&self) -> Arc<RwLock<CollectionMap>> {
        Arc::clone(&self.collections)
    }

    /// Whether any columnar or timeseries collection has an uncommitted memtable.
    pub(crate) fn has_dirty(&self) -> bool {
        let map = self.collections.read().unwrap_or_else(|e| e.into_inner());
        map.values()
            .any(|slot| slot.state.lock_or_recover().is_dirty())
    }
}
