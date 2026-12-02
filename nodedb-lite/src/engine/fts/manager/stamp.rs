// SPDX-License-Identifier: Apache-2.0

//! The system time one text write stamps, and how long its ended text lives.

use nodedb_fts::UNVERSIONED;

/// The stamp of one text write.
///
/// `ordinal` ends each replaced text and starts each new one. A cut before
/// it reads the replaced text, and a cut at or after it reads the new text.
///
/// `keep_history` is true when the write also stores a durable document
/// version. The ended text then stays as long as its document history. Any
/// other ended text lives until the version purge horizon passes `ordinal`.
/// Its memory is charged to a reservation the purge releases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TextStamp {
    pub(crate) ordinal: i64,
    pub(crate) keep_history: bool,
}

impl TextStamp {
    /// A write that changes no history. Only a rebuild or a restore at
    /// open takes it, before any reader exists.
    pub(crate) const UNVERSIONED: Self = Self {
        ordinal: UNVERSIONED,
        keep_history: false,
    };

    /// A write at `ordinal` whose ended text stays with its durable history.
    pub(crate) const fn kept(ordinal: i64) -> Self {
        Self {
            ordinal,
            keep_history: true,
        }
    }

    /// A write at `ordinal` whose ended text lives until the purge horizon.
    pub(crate) const fn transient(ordinal: i64) -> Self {
        Self {
            ordinal,
            keep_history: false,
        }
    }

    /// A write at `ordinal` that keeps its ended text when `keep_history` holds.
    pub(crate) const fn new(ordinal: i64, keep_history: bool) -> Self {
        Self {
            ordinal,
            keep_history,
        }
    }

    /// Whether the write ends and starts text versions at all.
    pub(crate) const fn is_versioned(self) -> bool {
        self.ordinal != UNVERSIONED
    }
}
