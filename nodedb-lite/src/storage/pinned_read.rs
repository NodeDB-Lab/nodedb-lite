// SPDX-License-Identifier: Apache-2.0

//! A read pinned to one published commit, and the cut captured with it.

use std::any::Any;
use std::collections::HashMap;
use std::sync::Arc;

#[cfg(feature = "array")]
use crate::engine::array::ArrayPublished;
#[cfg(feature = "columnar")]
use crate::engine::columnar::CollectionState;
use crate::engine::crdt::CrdtPublished;
#[cfg(feature = "graph")]
use crate::engine::graph::CsrPublished;
use crate::engine::timeseries::TimeseriesPublished;
use crate::error::LiteError;
use crate::nodedb::KvOverlay;
use crate::storage::publish_hook::CommitId;
use crate::storage::snapshot::{SnapshotCapture, SnapshotLease};

/// The published state one snapshot read observes.
///
/// The capture runs inside storage reader admission.
/// No commit publishes while it runs, so every field names the same commit.
/// Only [`crate::storage::snapshot::SnapshotCore`] captures one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SnapshotCut {
    /// The commit the pinned reader holds.
    pub commit: CommitId,
    /// The highest system-time ordinal any commit through `commit` published.
    /// Version engines read at it.
    pub ordinal: i64,
    /// The published source-write sequence number at capture.
    pub source_seq: u64,
    /// Wall-clock milliseconds at capture.
    pub captured_at_ms: u64,
}

/// A backend read transaction that a [`PinnedRead`] can hold.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) trait PinnableTxn: Any + Send + Sync {}
#[cfg(not(target_arch = "wasm32"))]
impl<T: Any + Send + Sync> PinnableTxn for T {}

/// A backend read transaction that a [`PinnedRead`] can hold.
#[cfg(target_arch = "wasm32")]
pub(crate) trait PinnableTxn: Any {}
#[cfg(target_arch = "wasm32")]
impl<T: Any> PinnableTxn for T {}

/// A shared handle on a [`PinnedRead`], as a snapshot scope holds it.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type SharedPin = std::sync::Arc<PinnedRead>;
/// A shared handle on a [`PinnedRead`], as a snapshot scope holds it. `Rc` on wasm, where a pin is `!Send`.
#[cfg(target_arch = "wasm32")]
pub(crate) type SharedPin = std::rc::Rc<PinnedRead>;

#[cfg(not(target_arch = "wasm32"))]
type ErasedTxn = Box<dyn Any + Send + Sync>;
#[cfg(target_arch = "wasm32")]
type ErasedTxn = Box<dyn Any>;

/// A backend reader and the store it reads.
struct PinnedTxn {
    store: usize,
    txn: ErasedTxn,
}

/// A read pinned to the commit its cut names.
///
/// Reads through the `StorageEngine` `*_in` methods see that commit, whatever commits later.
/// Dropping it releases the backend reader, then the purge horizon it holds.
/// A writer never waits on it.
///
/// A poisoned database handle refuses new `begin_snapshot_read` captures
/// (`ensure_usable()` inside `pagedb::Db::admit_current`), while open `PinnedRead`
/// handles continue reading their pinned commit (`ReadTxn` skips `ensure_usable`).
pub struct PinnedRead {
    pinned: Option<PinnedTxn>,
    cut: SnapshotCut,
    structural_seq: Arc<HashMap<String, u64>>,
    kv_overlay: Arc<KvOverlay>,
    crdt: Option<Arc<CrdtPublished>>,
    #[cfg(feature = "columnar")]
    columnar: HashMap<String, Arc<CollectionState>>,
    timeseries: Option<Arc<TimeseriesPublished>>,
    #[cfg(feature = "graph")]
    csr: Option<Arc<CsrPublished>>,
    #[cfg(feature = "array")]
    array: Option<Arc<ArrayPublished>>,
    /// Holds the purge horizon at or below `cut.ordinal`. It drops after the backend reader.
    lease: SnapshotLease,
}

impl PinnedRead {
    /// Hold `txn`, a reader of the store that `store` identifies, with the cut `capture` registered.
    pub(crate) fn pinned<T: PinnableTxn>(store: usize, txn: T, capture: SnapshotCapture) -> Self {
        Self {
            pinned: Some(PinnedTxn {
                store,
                txn: Box::new(txn),
            }),
            cut: capture.cut,
            structural_seq: capture.structural_seq,
            kv_overlay: capture.kv_overlay,
            crdt: capture.crdt,
            #[cfg(feature = "columnar")]
            columnar: capture.columnar,
            timeseries: capture.timeseries,
            #[cfg(feature = "graph")]
            csr: capture.csr,
            #[cfg(feature = "array")]
            array: capture.array,
            lease: capture.lease,
        }
    }

    /// A cut from an engine without a pinned reader. Its reads see the latest state.
    pub(crate) fn unpinned(capture: SnapshotCapture) -> Self {
        Self {
            pinned: None,
            cut: capture.cut,
            structural_seq: capture.structural_seq,
            kv_overlay: capture.kv_overlay,
            crdt: capture.crdt,
            #[cfg(feature = "columnar")]
            columnar: capture.columnar,
            timeseries: capture.timeseries,
            #[cfg(feature = "graph")]
            csr: capture.csr,
            #[cfg(feature = "array")]
            array: capture.array,
            lease: capture.lease,
        }
    }

    /// The cut captured with the pinned reader.
    pub fn cut(&self) -> &SnapshotCut {
        &self.cut
    }

    /// The commit every read through this pin observes.
    pub fn commit(&self) -> CommitId {
        self.cut.commit
    }

    /// The KV write-buffer overlay frozen when this read was captured.
    pub(crate) fn kv_overlay(&self) -> &KvOverlay {
        &self.kv_overlay
    }

    /// The CRDT directory captured at this pin's commit, when wired.
    pub(crate) fn crdt(&self) -> Option<&Arc<CrdtPublished>> {
        self.crdt.as_ref()
    }

    /// The immutable columnar state for `collection` captured at this pin's commit.
    #[cfg(feature = "columnar")]
    pub(crate) fn columnar_state(&self, collection: &str) -> Option<&Arc<CollectionState>> {
        self.columnar.get(collection)
    }

    /// Columnar collection names present when this pin was captured.
    #[cfg(feature = "columnar")]
    pub(crate) fn columnar_collection_names(&self) -> Vec<String> {
        self.columnar.keys().cloned().collect()
    }

    /// The timeseries state captured at this pin's commit, when wired.
    pub(crate) fn timeseries(&self) -> Option<&Arc<TimeseriesPublished>> {
        self.timeseries.as_ref()
    }

    /// The CSR directory captured at this pin's commit, when wired.
    #[cfg(feature = "graph")]
    pub(crate) fn csr(&self) -> Option<&Arc<CsrPublished>> {
        self.csr.as_ref()
    }

    /// The array state directory captured at this pin's commit, when wired.
    #[cfg(feature = "array")]
    pub(crate) fn array(&self) -> Option<&Arc<ArrayPublished>> {
        self.array.as_ref()
    }

    /// Fail with [`LiteError::SnapshotExpired`] if this pin has expired or was marked expiring.
    pub(crate) fn check_active(&self) -> Result<(), LiteError> {
        self.lease.check_active(self.cut.captured_at_ms)
    }

    /// Fail if this pin expired or if `name`'s structural epoch changed since capture.
    pub(crate) fn check_collection(&self, name: &str) -> Result<(), LiteError> {
        self.check_active()?;
        let captured = self.structural_seq.get(name).copied().unwrap_or(0);
        self.lease.core().check_collection_epoch(name, captured)
    }

    /// The backend reader of `store` that this read pins.
    pub(crate) fn txn<T: Any>(&self, store: usize) -> Result<&T, LiteError> {
        self.check_active()?;
        if self.pinned.is_none() {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "snapshot read at commit {} pins no reader: begin it on the store that reads it",
                    self.cut.commit.value()
                ),
            });
        }
        self.held_txn(store).ok_or_else(|| self.foreign())
    }

    /// The backend reader of `store`. `None` when this pin holds no reader of `store` of type `T`.
    pub(crate) fn held_txn<T: Any>(&self, store: usize) -> Option<&T> {
        let pinned = self
            .pinned
            .as_ref()
            .filter(|pinned| pinned.store == store)?;
        pinned.txn.downcast_ref::<T>()
    }

    /// Refuse a read that pins a backend reader. Engines without a pinned reader call this.
    pub(crate) fn require_unpinned(&self) -> Result<(), LiteError> {
        self.check_active()?;
        match self.pinned {
            Some(_) => Err(self.foreign()),
            None => Ok(()),
        }
    }

    fn foreign(&self) -> LiteError {
        LiteError::BadRequest {
            detail: format!(
                "snapshot read at commit {} pins a reader of another store: read through the store that began it",
                self.cut.commit.value()
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::snapshot::SnapshotCore;

    fn cut() -> SnapshotCapture {
        std::sync::Arc::new(SnapshotCore::starting_at(0)).capture(CommitId::new(3))
    }

    #[test]
    fn a_dropped_pin_releases_its_horizon() {
        let core = std::sync::Arc::new(SnapshotCore::starting_at(5));
        let pin = PinnedRead::pinned(1, 7u8, core.capture(CommitId::new(3)));
        core.publish_ordinal(9);
        assert_eq!(pin.cut().ordinal, 5);
        assert_eq!(core.horizon(), 5);
        drop(pin);
        assert_eq!(core.horizon(), 9);
        assert_eq!(core.open_pins(), 0);
    }

    #[test]
    fn unpinned_read_has_no_backend_reader() {
        let pin = PinnedRead::unpinned(cut());
        assert!(matches!(
            pin.txn::<u8>(1),
            Err(LiteError::BadRequest { .. })
        ));
        assert!(pin.require_unpinned().is_ok());
        assert_eq!(pin.commit(), CommitId::new(3));
    }

    #[test]
    fn pinned_read_serves_only_its_store_and_type() {
        let pin = PinnedRead::pinned(1, 7u8, cut());
        assert_eq!(pin.txn::<u8>(1).ok(), Some(&7u8));
        assert!(matches!(
            pin.txn::<u8>(2),
            Err(LiteError::BadRequest { .. })
        ));
        assert!(matches!(
            pin.txn::<u16>(1),
            Err(LiteError::BadRequest { .. })
        ));
        assert!(matches!(
            pin.require_unpinned(),
            Err(LiteError::BadRequest { .. })
        ));
    }

    #[test]
    fn held_txn_serves_only_its_store_and_type() {
        let pin = PinnedRead::pinned(1, 7u8, cut());
        assert_eq!(pin.held_txn::<u8>(1), Some(&7u8));
        assert!(pin.held_txn::<u8>(2).is_none());
        assert!(pin.held_txn::<u16>(1).is_none());
        assert!(PinnedRead::unpinned(cut()).held_txn::<u8>(1).is_none());
    }

    #[test]
    fn expired_or_invalidated_pin_fails_checks() {
        use crate::storage::snapshot::SnapshotLimits;

        let core = std::sync::Arc::new(SnapshotCore::with_limits(
            5,
            SnapshotLimits {
                max_open: 1,
                ..SnapshotLimits::default()
            },
        ));
        let first = PinnedRead::pinned(1, 7u8, core.capture(CommitId::new(1)));
        assert!(first.check_collection("orders").is_ok());

        core.bump_structural("orders");
        assert!(matches!(
            first.check_collection("orders"),
            Err(LiteError::SnapshotInvalidated { ref collection }) if collection == "orders"
        ));
        assert!(first.check_collection("users").is_ok());

        let _second = PinnedRead::pinned(1, 8u8, core.capture(CommitId::new(2)));
        assert!(matches!(
            first.check_active(),
            Err(LiteError::SnapshotExpired { .. })
        ));
        assert!(matches!(
            first.txn::<u8>(1),
            Err(LiteError::SnapshotExpired { .. })
        ));
    }
}
