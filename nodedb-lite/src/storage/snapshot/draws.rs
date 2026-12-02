// SPDX-License-Identifier: Apache-2.0

//! The system-time ordinals one write admission drew.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use super::registry::SnapshotCore;

/// The recorded high of draws that recorded nothing.
const NONE_DRAWN: i64 = i64::MIN;

/// The ordinals one write admission drew, for its store's published clock.
///
/// Each draw records here. The draws reach the clock only through [`Self::publish`].
/// A hooked commit publishes them under the reader gate.
/// The admission publishes the rest when it ends.
pub struct OrdinalDraws {
    core: Arc<SnapshotCore>,
    high: AtomicI64,
}

impl OrdinalDraws {
    /// Draws that publish to `core`.
    pub(crate) fn new(core: Arc<SnapshotCore>) -> Self {
        Self {
            core,
            high: AtomicI64::new(NONE_DRAWN),
        }
    }

    /// The snapshot core this admission's draws publish to.
    pub(crate) fn snapshots(&self) -> &Arc<SnapshotCore> {
        &self.core
    }

    /// Record a drawn or caller-chosen ordinal. `last` is the last ordinal of a run.
    pub(crate) fn record(&self, last: i64) {
        self.high.fetch_max(last, Ordering::AcqRel);
    }

    /// Raise the store's published clock to every ordinal recorded so far.
    pub(crate) fn publish(&self) {
        let high = self.high.load(Ordering::Acquire);
        if high != NONE_DRAWN {
            self.core.publish_ordinal(high);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn draws_reach_the_clock_only_on_publish() {
        let core = Arc::new(SnapshotCore::starting_at(0));
        let draws = OrdinalDraws::new(Arc::clone(&core));
        draws.publish();
        assert_eq!(
            core.horizon(),
            0,
            "draws that recorded nothing publish nothing"
        );
        draws.record(40);
        assert_eq!(core.horizon(), 0, "a recorded draw stays unpublished");
        draws.publish();
        assert_eq!(core.horizon(), 40);
    }

    #[test]
    fn publish_never_lowers_the_clock() {
        let core = Arc::new(SnapshotCore::starting_at(100));
        let draws = OrdinalDraws::new(Arc::clone(&core));
        draws.record(50);
        draws.publish();
        assert_eq!(core.horizon(), 100);
        draws.record(30);
        draws.record(150);
        draws.publish();
        assert_eq!(core.horizon(), 150);
    }
}
