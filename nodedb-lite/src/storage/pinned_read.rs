// SPDX-License-Identifier: Apache-2.0

//! A read pinned to one published commit, and the cut captured with it.

use std::any::Any;

use crate::error::LiteError;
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
pub struct PinnedRead {
    pinned: Option<PinnedTxn>,
    cut: SnapshotCut,
    /// Holds the purge horizon at or below `cut.ordinal`. It drops after the backend reader.
    _lease: SnapshotLease,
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
            _lease: capture.lease,
        }
    }

    /// A cut from an engine without a pinned reader. Its reads see the latest state.
    pub(crate) fn unpinned(capture: SnapshotCapture) -> Self {
        Self {
            pinned: None,
            cut: capture.cut,
            _lease: capture.lease,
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

    /// The backend reader of `store` that this read pins.
    pub(crate) fn txn<T: Any>(&self, store: usize) -> Result<&T, LiteError> {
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
}
