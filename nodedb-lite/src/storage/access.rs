// SPDX-License-Identifier: Apache-2.0

//! Whether a store accepts writes.

/// The write authority of an open store.
///
/// A [`ReadOnly`](StoreAccess::ReadOnly) store refuses every write with
/// [`LiteError::ReadOnly`](crate::LiteError::ReadOnly). A database over it
/// runs every open step in memory and persists nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreAccess {
    /// Reads and writes.
    ReadWrite,
    /// Reads only. The store bytes stay as they were at open.
    ReadOnly,
}

impl StoreAccess {
    /// Whether this access may change the store.
    #[must_use]
    pub const fn persists(self) -> bool {
        matches!(self, Self::ReadWrite)
    }
}

#[cfg(test)]
mod tests {
    use super::StoreAccess;

    #[test]
    fn only_read_write_persists() {
        assert!(StoreAccess::ReadWrite.persists());
        assert!(!StoreAccess::ReadOnly.persists());
    }
}
