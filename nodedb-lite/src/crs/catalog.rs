// SPDX-License-Identifier: Apache-2.0

//! Shared holder of the database's [`CustomCrsSet`].

use std::sync::{Arc, RwLock};

use nodedb_crs::{CrsContext, CustomCrsSet};

/// The user-defined CRS set, shared by every evaluation site.
///
/// The set is empty until a definition replaces it. A reader takes a snapshot
/// and never sees a replacement mid-statement.
#[derive(Debug, Default)]
pub struct CrsCatalog {
    set: RwLock<Arc<CustomCrsSet>>,
}

impl CrsCatalog {
    /// A catalog with no user-defined CRS.
    pub fn new() -> Self {
        Self::default()
    }

    /// The current set.
    pub fn snapshot(&self) -> Arc<CustomCrsSet> {
        let guard = self.set.read().unwrap_or_else(|p| p.into_inner());
        Arc::clone(&guard)
    }

    /// Adopt `set` for every statement that starts after this call.
    pub fn replace(&self, set: CustomCrsSet) {
        let mut guard = self.set.write().unwrap_or_else(|p| p.into_inner());
        *guard = Arc::new(set);
    }

    /// A context for one statement, resolving against the current set.
    pub fn context(&self) -> CrsContext<'static> {
        CrsContext::shared(self.snapshot())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn starts_empty_and_adopts_a_replacement() {
        let catalog = CrsCatalog::new();
        assert!(catalog.snapshot().is_empty());
        let before = catalog.context();
        catalog.replace(CustomCrsSet::new());
        assert!(before.custom_set().is_empty());
    }
}
