// SPDX-License-Identifier: Apache-2.0

//! Proof that a system-time draw runs under write admission.

use super::coordinator::{TextMutationGuard, TextMutationPermit};
use crate::storage::snapshot::OrdinalDraws;

/// Proof that the holder borrows a live write admission.
///
/// Only a [`TextMutationPermit`] or a [`TextMutationGuard`] creates one. The
/// lifetime ties the proof to that borrow, so no proof outlives its admission.
/// Every system-time draw takes one. The draw records its ordinal in the
/// admission's [`OrdinalDraws`], for the store's published clock.
#[derive(Clone, Copy)]
pub(crate) struct OrdinalAdmission<'a>(&'a OrdinalDraws);

impl TextMutationPermit {
    /// The proof that this permit admits a system-time draw.
    pub(crate) fn ordinal_admission(&self) -> OrdinalAdmission<'_> {
        OrdinalAdmission(self.draws().as_ref())
    }
}

impl TextMutationGuard {
    /// The proof that this guard admits a system-time draw.
    pub(crate) fn ordinal_admission(&self) -> OrdinalAdmission<'_> {
        self.permit().ordinal_admission()
    }
}

impl OrdinalAdmission<'_> {
    /// Record `last`, the last ordinal a draw under this admission stamps.
    pub(crate) fn record(self, last: i64) {
        self.0.record(last);
    }
}

/// Where a write takes its system-time ordinals from.
#[derive(Clone, Copy)]
pub(crate) enum SystemStamp<'a> {
    /// An ordinal the caller chose, such as the first ordinal of a run it drew.
    At(i64),
    /// An ordinal a plan names. The run it starts folds into the clock under admission.
    Planned(i64, OrdinalAdmission<'a>),
    /// Fresh ordinals drawn under write admission.
    Fresh(OrdinalAdmission<'a>),
}

impl<'a> SystemStamp<'a> {
    /// The plan's named ordinal when it names one, else fresh ordinals
    /// drawn under `admission`.
    pub(crate) fn or_fresh(system_from: Option<i64>, admission: OrdinalAdmission<'a>) -> Self {
        match system_from {
            Some(stamp) => Self::Planned(stamp, admission),
            None => Self::Fresh(admission),
        }
    }

    /// The ordinal of a write that stamps one version.
    pub(crate) fn one(self) -> i64 {
        match self {
            Self::At(stamp) => stamp,
            Self::Planned(stamp, admission) => {
                crate::runtime::observe_system_ordinal(admission, stamp);
                stamp
            }
            Self::Fresh(admission) => crate::runtime::next_system_ordinal(admission),
        }
    }

    /// The first ordinal of a run of `count`. A caller-chosen ordinal starts the run.
    pub(crate) fn first_of(self, count: usize) -> i64 {
        match self {
            Self::At(stamp) => stamp,
            Self::Planned(stamp, admission) => {
                let span = i64::try_from(count.max(1)).unwrap_or(i64::MAX);
                crate::runtime::observe_system_ordinal(admission, stamp.saturating_add(span - 1));
                stamp
            }
            Self::Fresh(admission) => crate::runtime::reserve_system_ordinals(admission, count),
        }
    }
}

/// The draws every test-only proof records into. No store publishes them.
#[cfg(test)]
static TEST_DRAWS: std::sync::LazyLock<OrdinalDraws> = std::sync::LazyLock::new(|| {
    OrdinalDraws::new(std::sync::Arc::new(
        crate::storage::snapshot::SnapshotCore::starting_at(0),
    ))
});

#[cfg(test)]
impl OrdinalAdmission<'static> {
    /// A proof without admission, for unit tests that stamp rows directly.
    pub(crate) fn for_tests() -> Self {
        OrdinalAdmission(&TEST_DRAWS)
    }
}

#[cfg(test)]
impl<'a> OrdinalAdmission<'a> {
    /// A proof that records into `draws`, for tests that read what a draw recorded.
    pub(crate) fn recording(draws: &'a OrdinalDraws) -> Self {
        OrdinalAdmission(draws)
    }
}
