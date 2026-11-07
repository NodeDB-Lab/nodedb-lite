// SPDX-License-Identifier: Apache-2.0

//! Shared holder of the database's [`CustomCrsSet`].

use std::sync::{Arc, RwLock};

use nodedb_crs::{CrsContext, CustomCrsSet};

use super::store;
use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

/// The user-defined CRS set, shared by every evaluation site.
///
/// The set is empty until open loads the stored set. A reader takes a
/// snapshot and never sees a replacement mid-statement. A change goes
/// through [`CrsCatalog::begin_write`], which stores the set before readers
/// see it.
#[derive(Debug, Default)]
pub struct CrsCatalog {
    set: RwLock<Arc<CustomCrsSet>>,
    /// Serializes changes. Each change reads the current set, stores the
    /// next set, then swaps it in, with no other change in between.
    writes: tokio::sync::Mutex<()>,
}

/// The right to change the set, held from the read to the swap.
pub(crate) struct CrsWrite<'a> {
    catalog: &'a CrsCatalog,
    _exclusive: tokio::sync::MutexGuard<'a, ()>,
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

    /// A context for one statement, resolving against the current set.
    pub fn context(&self) -> CrsContext<'static> {
        CrsContext::shared(self.snapshot())
    }

    /// Adopt the stored set. Open calls this before any index rebuild
    /// resolves an SRID.
    pub(crate) async fn load<S: StorageEngine + ?Sized>(
        &self,
        storage: &S,
    ) -> Result<(), LiteError> {
        let _exclusive = self.writes.lock().await;
        let set = store::read(storage).await?;
        self.swap(set);
        Ok(())
    }

    /// Wait for every earlier change, then hold the right to change the set.
    pub(crate) async fn begin_write(&self) -> CrsWrite<'_> {
        CrsWrite {
            catalog: self,
            _exclusive: self.writes.lock().await,
        }
    }

    fn swap(&self, set: CustomCrsSet) {
        let mut guard = self.set.write().unwrap_or_else(|p| p.into_inner());
        *guard = Arc::new(set);
    }
}

impl CrsWrite<'_> {
    /// The set this change starts from.
    pub(crate) fn current(&self) -> Arc<CustomCrsSet> {
        self.catalog.snapshot()
    }

    /// Store `next`, then adopt it for every statement that starts after
    /// this call. A failed write leaves the current set in place.
    pub(crate) async fn commit<S: StorageEngine + ?Sized>(
        self,
        storage: &S,
        next: CustomCrsSet,
    ) -> Result<(), LiteError> {
        store::write(storage, &next).await?;
        self.catalog.swap(next);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use nodedb_crs::{Srid, parse_proj_string};

    fn one_crs() -> CustomCrsSet {
        let srid = Srid::new(910_020).expect("user code");
        let def =
            parse_proj_string(srid, "tm", "+proj=tmerc +lon_0=101 +ellps=GRS80").expect("parses");
        let mut set = CustomCrsSet::new();
        set.define(def).expect("define");
        set
    }

    #[tokio::test]
    async fn a_commit_is_stored_and_loads_into_a_new_catalog() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let catalog = CrsCatalog::new();
        assert!(catalog.snapshot().is_empty());
        let before = catalog.context();

        let write = catalog.begin_write().await;
        assert!(write.current().is_empty());
        write.commit(&storage, one_crs()).await.expect("commit");
        assert_eq!(*catalog.snapshot(), one_crs());
        assert!(before.custom_set().is_empty());

        let reopened = CrsCatalog::new();
        reopened.load(&storage).await.expect("load");
        assert_eq!(*reopened.snapshot(), one_crs());
    }
}
