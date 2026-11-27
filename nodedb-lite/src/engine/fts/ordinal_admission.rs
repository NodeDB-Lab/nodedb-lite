// SPDX-License-Identifier: Apache-2.0

//! Proof that a system-time draw runs under write admission.

use std::marker::PhantomData;

use super::coordinator::{TextMutationGuard, TextMutationPermit};

/// Proof that the holder borrows a live write admission.
///
/// Only a [`TextMutationPermit`] or a [`TextMutationGuard`] creates one. The
/// lifetime ties the proof to that borrow, so no proof outlives its admission.
/// Every system-time draw takes one.
#[derive(Clone, Copy)]
pub(crate) struct OrdinalAdmission<'a>(PhantomData<&'a ()>);

impl TextMutationPermit {
    /// The proof that this permit admits a system-time draw.
    pub(crate) fn ordinal_admission(&self) -> OrdinalAdmission<'_> {
        OrdinalAdmission(PhantomData)
    }
}

impl TextMutationGuard {
    /// The proof that this guard admits a system-time draw.
    pub(crate) fn ordinal_admission(&self) -> OrdinalAdmission<'_> {
        self.permit().ordinal_admission()
    }
}

/// Where a write takes its system-time ordinals from.
#[derive(Clone, Copy)]
pub(crate) enum SystemStamp<'a> {
    /// An ordinal the caller fixed, such as the ordinal of a remote change.
    At(i64),
    /// Fresh ordinals drawn under write admission.
    Fresh(OrdinalAdmission<'a>),
}

impl<'a> SystemStamp<'a> {
    /// The plan's fixed ordinal when it names one, else fresh ordinals
    /// drawn under `admission`.
    pub(crate) fn or_fresh(system_from: Option<i64>, admission: OrdinalAdmission<'a>) -> Self {
        system_from.map_or(Self::Fresh(admission), Self::At)
    }

    /// The ordinal of a write that stamps one version.
    pub(crate) fn one(self) -> i64 {
        match self {
            Self::At(stamp) => stamp,
            Self::Fresh(admission) => crate::runtime::next_system_ordinal(admission),
        }
    }

    /// The first ordinal of a run of `count`. A fixed ordinal starts the run.
    pub(crate) fn first_of(self, count: usize) -> i64 {
        match self {
            Self::At(stamp) => stamp,
            Self::Fresh(admission) => crate::runtime::reserve_system_ordinals(admission, count),
        }
    }
}

#[cfg(test)]
impl OrdinalAdmission<'static> {
    /// A proof without admission, for unit tests that stamp rows directly.
    pub(crate) fn for_tests() -> Self {
        OrdinalAdmission(PhantomData)
    }
}
