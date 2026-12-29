// SPDX-License-Identifier: Apache-2.0

//! Open snapshot pins, purge horizon, retention limits, and structural epochs.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock, Weak};

use super::clock::PublishedClock;
use super::limits::SnapshotLimits;
#[cfg(feature = "array")]
use crate::engine::array::ArrayPublished;
#[cfg(feature = "columnar")]
use crate::engine::columnar::{CollectionMap, CollectionState};
use crate::engine::crdt::CrdtPublished;
#[cfg(feature = "graph")]
use crate::engine::graph::CsrPublished;
use crate::engine::timeseries::TimeseriesPublished;
use crate::error::LiteError;
use crate::nodedb::{KvLocalState, KvOverlay, LockExt};
use crate::storage::pinned_read::SnapshotCut;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

/// The published clock, open pins, limits, and per-collection structural epochs of one store.
///
/// One mutex guards all fields, so a horizon or epoch check never races a capture.
/// The mutex is a leaf: no lock is taken and nothing awaits while it is held.
pub struct SnapshotCore {
    state: Mutex<CoreState>,
    kv_local: OnceLock<Weak<KvLocalState>>,
    crdt_published: OnceLock<Weak<Mutex<Arc<CrdtPublished>>>>,
    timeseries_published: OnceLock<Weak<Mutex<Arc<TimeseriesPublished>>>>,
    #[cfg(feature = "graph")]
    csr_published: OnceLock<Weak<Mutex<Arc<CsrPublished>>>>,
    #[cfg(feature = "array")]
    array_published: OnceLock<Weak<Mutex<Arc<ArrayPublished>>>>,
}

struct CoreState {
    clock: PublishedClock,
    limits: SnapshotLimits,
    starvation_streak: u32,
    next_id: u64,
    open: BTreeMap<u64, PinRecord>,
    /// Open pins by the ordinal they read at, with the count at each ordinal.
    pins: BTreeMap<i64, usize>,
    #[cfg(feature = "columnar")]
    columnar_collections: Option<Weak<RwLock<CollectionMap>>>,
    structural_seq: Arc<HashMap<String, u64>>,
}

struct PinRecord {
    captured_at_ms: u64,
    expiring: Arc<AtomicBool>,
}

/// A captured cut, the lease that registers it, and the captured structural epochs and engine snapshots.
pub struct SnapshotCapture {
    pub(crate) cut: SnapshotCut,
    pub(crate) lease: SnapshotLease,
    pub(crate) structural_seq: Arc<HashMap<String, u64>>,
    pub(crate) kv_overlay: Arc<KvOverlay>,
    pub(crate) crdt: Option<Arc<CrdtPublished>>,
    #[cfg(feature = "columnar")]
    pub(crate) columnar: HashMap<String, Arc<CollectionState>>,
    pub(crate) timeseries: Option<Arc<TimeseriesPublished>>,
    #[cfg(feature = "graph")]
    pub(crate) csr: Option<Arc<CsrPublished>>,
    #[cfg(feature = "array")]
    pub(crate) array: Option<Arc<ArrayPublished>>,
}

/// Holds the purge horizon at or below one pin's ordinal until it drops.
pub struct SnapshotLease {
    core: Arc<SnapshotCore>,
    id: u64,
    ordinal: i64,
    expiring: Arc<AtomicBool>,
    max_age_ms: u64,
}

impl SnapshotLease {
    /// Fail if this pin was marked expiring or exceeded its `max_age_ms` bound.
    pub(crate) fn check_active(&self, captured_at_ms: u64) -> Result<(), LiteError> {
        if self.expiring.load(Ordering::Acquire) {
            return Err(LiteError::SnapshotExpired {
                reason: "snapshot evicted or exceeded retention limits".into(),
            });
        }
        let age_ms = crate::runtime::now_millis().saturating_sub(captured_at_ms);
        if age_ms > self.max_age_ms {
            self.expiring.store(true, Ordering::Release);
            return Err(LiteError::SnapshotExpired {
                reason: format!(
                    "snapshot exceeded max age ({age_ms}ms > {}ms)",
                    self.max_age_ms
                ),
            });
        }
        Ok(())
    }

    pub(crate) fn core(&self) -> &Arc<SnapshotCore> {
        &self.core
    }
}

/// Publication helper that bumps `collection`'s structural epoch inside `at_publish`.
#[derive(Clone)]
pub(crate) struct StructuralEpochBump {
    snapshots: Arc<SnapshotCore>,
    collection: String,
}

impl StructuralEpochBump {
    pub(crate) fn new(snapshots: &Arc<SnapshotCore>, collection: impl Into<String>) -> Self {
        Self {
            snapshots: Arc::clone(snapshots),
            collection: collection.into(),
        }
    }
}

impl PreparedSourcePublication for StructuralEpochBump {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        self.snapshots.bump_structural(&self.collection);
        PublishNotes::new()
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

impl SnapshotCore {
    /// A store's core, starting at the current ordinal. Every later draw is above it.
    pub(crate) fn new() -> Self {
        Self::starting_at(crate::runtime::seal_system_ordinal())
    }

    /// A core whose high-water starts at `ordinal` with default limits.
    pub(crate) fn starting_at(ordinal: i64) -> Self {
        Self::with_limits(ordinal, SnapshotLimits::default())
    }

    /// A core whose high-water starts at `ordinal` and enforces `limits`.
    pub(crate) fn with_limits(ordinal: i64, limits: SnapshotLimits) -> Self {
        Self {
            state: Mutex::new(CoreState {
                clock: PublishedClock::starting_at(ordinal),
                limits,
                starvation_streak: 0,
                next_id: 0,
                open: BTreeMap::new(),
                pins: BTreeMap::new(),
                #[cfg(feature = "columnar")]
                columnar_collections: None,
                structural_seq: Arc::new(HashMap::new()),
            }),
            kv_local: OnceLock::new(),
            crdt_published: OnceLock::new(),
            timeseries_published: OnceLock::new(),
            #[cfg(feature = "graph")]
            csr_published: OnceLock::new(),
            #[cfg(feature = "array")]
            array_published: OnceLock::new(),
        }
    }

    /// Wire `kv_local` so snapshot captures freeze its KV write-buffer overlay.
    pub(crate) fn set_kv_local(&self, kv_local: &Arc<KvLocalState>) {
        let _ = self.kv_local.set(Arc::downgrade(kv_local));
    }

    /// Wire the CRDT published directory handle so snapshot captures freeze `CrdtPublished`.
    pub(crate) fn set_crdt_published(&self, crdt_published: &Arc<Mutex<Arc<CrdtPublished>>>) {
        let _ = self.crdt_published.set(Arc::downgrade(crdt_published));
    }

    /// Wire the columnar collection map so snapshot captures freeze each collection's state.
    #[cfg(feature = "columnar")]
    pub(crate) fn set_columnar_collections(&self, collections: &Arc<RwLock<CollectionMap>>) {
        self.state.lock_or_recover().columnar_collections = Some(Arc::downgrade(collections));
    }

    /// Wire the timeseries published handle so snapshot captures freeze `TimeseriesPublished`.
    pub(crate) fn set_timeseries_published(
        &self,
        timeseries_published: &Arc<Mutex<Arc<TimeseriesPublished>>>,
    ) {
        let _ = self
            .timeseries_published
            .set(Arc::downgrade(timeseries_published));
    }

    /// Wire the CSR published handle so snapshot captures freeze `CsrPublished`.
    #[cfg(feature = "graph")]
    pub(crate) fn set_csr_published(&self, csr_published: &Arc<Mutex<Arc<CsrPublished>>>) {
        let _ = self.csr_published.set(Arc::downgrade(csr_published));
    }

    /// Wire the array published handle so snapshot captures freeze `ArrayPublished`.
    #[cfg(feature = "array")]
    pub(crate) fn set_array_published(&self, array_published: &Arc<Mutex<Arc<ArrayPublished>>>) {
        let _ = self.array_published.set(Arc::downgrade(array_published));
    }

    fn capture_kv_overlay(&self) -> Arc<KvOverlay> {
        match self.kv_local.get().and_then(Weak::upgrade) {
            Some(kv_local) => {
                let buf = kv_local.write_buf.lock_or_recover();
                Arc::clone(&buf.overlay)
            }
            None => Arc::new(HashMap::new()),
        }
    }

    fn capture_crdt(&self) -> Option<Arc<CrdtPublished>> {
        self.crdt_published
            .get()
            .and_then(Weak::upgrade)
            .map(|handle| Arc::clone(&*handle.lock_or_recover()))
    }

    #[cfg(feature = "columnar")]
    fn capture_columnar(&self) -> HashMap<String, Arc<CollectionState>> {
        let collections = self
            .state
            .lock_or_recover()
            .columnar_collections
            .as_ref()
            .and_then(Weak::upgrade);
        let Some(collections) = collections else {
            return HashMap::new();
        };
        let guard = match collections.read() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        guard
            .iter()
            .map(|(name, slot)| (name.clone(), slot.snapshot()))
            .collect()
    }

    fn capture_timeseries(&self) -> Option<Arc<TimeseriesPublished>> {
        self.timeseries_published
            .get()
            .and_then(Weak::upgrade)
            .map(|handle| Arc::clone(&*handle.lock_or_recover()))
    }

    #[cfg(feature = "graph")]
    fn capture_csr(&self) -> Option<Arc<CsrPublished>> {
        self.csr_published
            .get()
            .and_then(Weak::upgrade)
            .map(|handle| Arc::clone(&*handle.lock_or_recover()))
    }

    #[cfg(feature = "array")]
    fn capture_array(&self) -> Option<Arc<ArrayPublished>> {
        self.array_published
            .get()
            .and_then(Weak::upgrade)
            .map(|handle| Arc::clone(&*handle.lock_or_recover()))
    }

    /// A core of no store, for tests that capture outside a database.
    #[cfg(test)]
    pub(crate) fn for_tests() -> Arc<Self> {
        Arc::new(Self::starting_at(0))
    }

    /// Update the retention and concurrency limits enforced on open pins.
    pub(crate) fn set_limits(&self, limits: SnapshotLimits) {
        self.state.lock_or_recover().limits = limits;
    }

    /// Mark the oldest non-expiring open pin expiring when retained bytes exceed `max_retained_bytes`.
    pub(crate) fn enforce_retained_bytes(&self, retained_bytes: u64) -> usize {
        let state = self.state.lock_or_recover();
        if retained_bytes <= state.limits.max_retained_bytes {
            return 0;
        }
        for rec in state.open.values() {
            if !rec.expiring.load(Ordering::Acquire) {
                rec.expiring.store(true, Ordering::Release);
                return 1;
            }
        }
        0
    }

    /// Record whether storage compaction declined due to pinned readers and expire pins on starvation.
    pub(crate) fn record_compaction_outcome(&self, declined_readers_pinned: bool) -> bool {
        let mut state = self.state.lock_or_recover();
        if !declined_readers_pinned || state.open.is_empty() {
            state.starvation_streak = 0;
            return false;
        }
        state.starvation_streak = state.starvation_streak.saturating_add(1);
        if state.limits.compaction_starvation > 0
            && state.starvation_streak >= state.limits.compaction_starvation
        {
            for rec in state.open.values() {
                rec.expiring.store(true, Ordering::Release);
            }
            state.starvation_streak = 0;
            return true;
        }
        false
    }

    /// Raise the published high-water to `ordinal`.
    pub(crate) fn publish_ordinal(&self, ordinal: i64) {
        self.state.lock_or_recover().clock.advance(ordinal);
    }

    /// Advance the published source-write sequence number on commit publication.
    pub(crate) fn bump_source_seq(&self) {
        self.state.lock_or_recover().clock.advance_source_seq();
    }

    /// The current published source-write sequence number.
    pub(crate) fn source_seq(&self) -> u64 {
        self.state.lock_or_recover().clock.source_seq()
    }

    /// Record a completed structural change on `collection`, invalidating older pins.
    pub(crate) fn bump_structural(&self, collection: &str) {
        let mut state = self.state.lock_or_recover();
        let structural_seq = Arc::make_mut(&mut state.structural_seq);
        let seq = structural_seq.entry(collection.to_owned()).or_insert(0);
        *seq = seq.wrapping_add(1);
    }

    /// Fail with `SnapshotInvalidated` if `collection`'s structural epoch moved past `captured`.
    pub(crate) fn check_collection_epoch(
        &self,
        collection: &str,
        captured: u64,
    ) -> Result<(), LiteError> {
        let current = self
            .state
            .lock_or_recover()
            .structural_seq
            .get(collection)
            .copied()
            .unwrap_or(0);
        if current != captured {
            return Err(LiteError::SnapshotInvalidated {
                collection: collection.to_owned(),
            });
        }
        Ok(())
    }

    /// Capture the cut of `commit` and register its pin.
    ///
    /// Expires over-age open pins and marks the oldest active pin(s) expiring
    /// while `max_open` is reached. Runs inside storage reader admission.
    pub(crate) fn capture(self: &Arc<Self>, commit: CommitId) -> SnapshotCapture {
        let now_ms = crate::runtime::now_millis();
        let expiring = Arc::new(AtomicBool::new(false));
        let (ordinal, source_seq, id, max_age_ms, structural_seq) = {
            let mut state = self.state.lock_or_recover();
            let max_age_ms = state.limits.max_age_ms;
            let max_open = state.limits.max_open;

            if max_open == 0 {
                expiring.store(true, Ordering::Release);
                for rec in state.open.values() {
                    rec.expiring.store(true, Ordering::Release);
                }
            } else {
                let mut non_expiring = 0usize;
                for rec in state.open.values() {
                    if rec.expiring.load(Ordering::Acquire) {
                        continue;
                    }
                    if now_ms.saturating_sub(rec.captured_at_ms) > max_age_ms {
                        rec.expiring.store(true, Ordering::Release);
                    } else {
                        non_expiring += 1;
                    }
                }
                if non_expiring >= max_open {
                    for rec in state.open.values() {
                        if !rec.expiring.load(Ordering::Acquire) {
                            rec.expiring.store(true, Ordering::Release);
                            non_expiring -= 1;
                            if non_expiring < max_open {
                                break;
                            }
                        }
                    }
                }
            }

            let ordinal = state.clock.ordinal_hw();
            let source_seq = state.clock.source_seq();
            let id = state.next_id;
            state.next_id = state.next_id.saturating_add(1);
            state.open.insert(
                id,
                PinRecord {
                    captured_at_ms: now_ms,
                    expiring: Arc::clone(&expiring),
                },
            );
            *state.pins.entry(ordinal).or_insert(0) += 1;
            let structural_seq = Arc::clone(&state.structural_seq);
            (ordinal, source_seq, id, max_age_ms, structural_seq)
        };
        let kv_overlay = self.capture_kv_overlay();
        let crdt = self.capture_crdt();
        #[cfg(feature = "columnar")]
        let columnar = self.capture_columnar();
        let timeseries = self.capture_timeseries();
        #[cfg(feature = "graph")]
        let csr = self.capture_csr();
        #[cfg(feature = "array")]
        let array = self.capture_array();
        SnapshotCapture {
            cut: SnapshotCut {
                commit,
                ordinal,
                source_seq,
                captured_at_ms: now_ms,
            },
            lease: SnapshotLease {
                core: Arc::clone(self),
                id,
                ordinal,
                expiring,
                max_age_ms,
            },
            structural_seq,
            kv_overlay,
            crdt,
            #[cfg(feature = "columnar")]
            columnar,
            timeseries,
            #[cfg(feature = "graph")]
            csr,
            #[cfg(feature = "array")]
            array,
        }
    }

    /// The ordinal a purge drops history at or below.
    ///
    /// It is the lowest open pin, or the published high-water when no pin is open.
    pub(crate) fn horizon(&self) -> i64 {
        let state = self.state.lock_or_recover();
        let hw = state.clock.ordinal_hw();
        state
            .pins
            .keys()
            .next()
            .map_or(hw, |&lowest| lowest.min(hw))
    }

    /// The lowest open pin's horizon ordinal (`lowest.min(hw)`), or `None` when no pin is open.
    pub(crate) fn pin_horizon(&self) -> Option<i64> {
        let state = self.state.lock_or_recover();
        let lowest = *state.pins.keys().next()?;
        Some(lowest.min(state.clock.ordinal_hw()))
    }

    /// The number of open pins.
    #[cfg(test)]
    pub(crate) fn open_pins(&self) -> usize {
        self.state.lock_or_recover().open.len()
    }
}

impl Drop for SnapshotLease {
    fn drop(&mut self) {
        let mut state = self.core.state.lock_or_recover();
        let _ = state.open.remove(&self.id);
        if state.open.is_empty() {
            state.starvation_streak = 0;
        }
        if let Entry::Occupied(mut pins) = state.pins.entry(self.ordinal) {
            let left = pins.get().saturating_sub(1);
            if left == 0 {
                pins.remove();
            } else {
                *pins.get_mut() = left;
            }
        }
    }
}

#[cfg(test)]
#[path = "registry_tests.rs"]
mod tests;
