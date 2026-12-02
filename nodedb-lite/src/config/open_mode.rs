// SPDX-License-Identifier: Apache-2.0

//! How an open treats the store it names.

use serde::{Deserialize, Serialize};

/// What a path or OPFS open does with the store it names.
///
/// - [`Create`](OpenMode::Create) opens the store, and creates it when it is
///   missing.
/// - [`OpenExisting`](OpenMode::OpenExisting) opens the store for reads and
///   writes. A missing store fails with
///   [`LiteError::StoreNotFound`](crate::LiteError::StoreNotFound). That
///   open creates nothing: no directory, no file, no salt sidecar.
/// - [`ReadOnly`](OpenMode::ReadOnly) opens an existing store and writes
///   nothing to it. Every write returns
///   [`LiteError::ReadOnly`](crate::LiteError::ReadOnly). The native
///   `NodeDbLite::open_read_only` describes the full contract.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OpenMode {
    /// Open the store, creating it when missing.
    #[default]
    Create,
    /// Open an existing store for reads and writes.
    OpenExisting,
    /// Open an existing store for reads only.
    ReadOnly,
}

impl OpenMode {
    /// Whether this open may create a missing store.
    #[must_use]
    pub const fn creates(self) -> bool {
        matches!(self, Self::Create)
    }

    /// Whether this open takes write authority over the store.
    #[must_use]
    pub const fn writes(self) -> bool {
        matches!(self, Self::Create | Self::OpenExisting)
    }
}

#[cfg(test)]
mod tests {
    use super::OpenMode;

    #[test]
    fn only_create_creates_and_only_read_only_refuses_writes() {
        assert!(OpenMode::Create.creates());
        assert!(!OpenMode::OpenExisting.creates());
        assert!(!OpenMode::ReadOnly.creates());
        assert!(OpenMode::Create.writes());
        assert!(OpenMode::OpenExisting.writes());
        assert!(!OpenMode::ReadOnly.writes());
        assert_eq!(OpenMode::default(), OpenMode::Create);
    }
}
