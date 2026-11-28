// SPDX-License-Identifier: Apache-2.0

//! Open snapshot pins and the purge horizon they hold.

use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Arc, Mutex};

use super::clock::PublishedClock;
use crate::nodedb::LockExt;
use crate::storage::pinned_read::SnapshotCut;
use crate::storage::publish_hook::CommitId;

/// The published clock and the open pins of one store.
///
/// One mutex guards both, so a horizon never misses a pin whose capture raced it.
/// The mutex is a leaf: no lock is taken and nothing awaits while it is held.
pub struct SnapshotCore {
    state: Mutex<CoreState>,
}

struct CoreState {
    clock: PublishedClock,
    /// Open pins by the ordinal they read at, with the count at each ordinal.
    pins: BTreeMap<i64, usize>,
}

/// A captured cut and the lease that registers it.
pub struct SnapshotCapture {
    pub(crate) cut: SnapshotCut,
    pub(crate) lease: SnapshotLease,
}

/// Holds the purge horizon at or below one pin's ordinal until it drops.
pub struct SnapshotLease {
    core: Arc<SnapshotCore>,
    ordinal: i64,
}

impl SnapshotCore {
    /// A store's core, starting at the current ordinal. Every later draw is above it.
    pub(crate) fn new() -> Self {
        Self::starting_at(crate::runtime::seal_system_ordinal())
    }

    /// A core whose high-water starts at `ordinal`.
    pub(crate) fn starting_at(ordinal: i64) -> Self {
        Self {
            state: Mutex::new(CoreState {
                clock: PublishedClock::starting_at(ordinal),
                pins: BTreeMap::new(),
            }),
        }
    }

    /// A core of no store, for tests that capture outside a database.
    #[cfg(test)]
    pub(crate) fn for_tests() -> Arc<Self> {
        Arc::new(Self::starting_at(0))
    }

    /// Raise the published high-water to `ordinal`.
    pub(crate) fn publish_ordinal(&self, ordinal: i64) {
        self.state.lock_or_recover().clock.advance(ordinal);
    }

    /// Capture the cut of `commit` and register its pin.
    ///
    /// The capture runs inside storage reader admission. No commit publishes while it runs.
    pub(crate) fn capture(self: &Arc<Self>, commit: CommitId) -> SnapshotCapture {
        let ordinal = {
            let mut state = self.state.lock_or_recover();
            let ordinal = state.clock.ordinal_hw();
            *state.pins.entry(ordinal).or_insert(0) += 1;
            ordinal
        };
        SnapshotCapture {
            cut: SnapshotCut {
                commit,
                ordinal,
                captured_at_ms: crate::runtime::now_millis(),
            },
            lease: SnapshotLease {
                core: Arc::clone(self),
                ordinal,
            },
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

    /// The number of open pins.
    #[cfg(test)]
    pub(crate) fn open_pins(&self) -> usize {
        self.state.lock_or_recover().pins.values().sum()
    }
}

impl Drop for SnapshotLease {
    fn drop(&mut self) {
        let mut state = self.core.state.lock_or_recover();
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
mod tests {
    use super::*;

    fn core(at: i64) -> Arc<SnapshotCore> {
        Arc::new(SnapshotCore::starting_at(at))
    }

    #[test]
    fn capture_reads_the_published_high_water() {
        let core = core(7);
        let first = core.capture(CommitId::new(1));
        assert_eq!(first.cut.ordinal, 7);
        assert_eq!(first.cut.commit, CommitId::new(1));
        core.publish_ordinal(12);
        let second = core.capture(CommitId::new(2));
        assert_eq!(second.cut.ordinal, 12);
        assert!(second.cut.captured_at_ms > 0);
    }

    #[test]
    fn horizon_is_the_high_water_without_pins() {
        let core = core(7);
        assert_eq!(core.horizon(), 7);
        core.publish_ordinal(30);
        assert_eq!(core.horizon(), 30);
        assert_eq!(core.open_pins(), 0);
    }

    #[test]
    fn a_lease_holds_the_horizon_until_dropped() {
        let core = core(7);
        let pinned = core.capture(CommitId::new(1));
        core.publish_ordinal(30);
        assert_eq!(core.horizon(), 7, "the open pin holds the horizon");
        let later = core.capture(CommitId::new(2));
        assert_eq!(core.horizon(), 7);
        drop(pinned);
        assert_eq!(core.horizon(), 30);
        drop(later);
        assert_eq!(core.horizon(), 30);
        assert_eq!(core.open_pins(), 0);
    }

    #[test]
    fn equal_ordinal_pins_count_separately() {
        let core = core(7);
        let first = core.capture(CommitId::new(1));
        let second = core.capture(CommitId::new(1));
        core.publish_ordinal(30);
        assert_eq!(core.open_pins(), 2);
        drop(first);
        assert_eq!(core.open_pins(), 1);
        assert_eq!(
            core.horizon(),
            7,
            "the second pin at the same ordinal still holds it"
        );
        drop(second);
        assert_eq!(core.horizon(), 30);
    }
}
