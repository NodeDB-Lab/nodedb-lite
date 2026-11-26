// SPDX-License-Identifier: Apache-2.0

//! The `PagedbStorage` handle, its VFS aliases, and the shared `OpenOptions`.

use std::sync::Arc;

use pagedb::Db;
use pagedb::options::{OpenOptions, RetainPolicy};
use pagedb::vfs::Vfs;
use pagedb::vfs::memory::MemVfs;

#[cfg(not(target_arch = "wasm32"))]
use pagedb::vfs::DefaultVfs;

/// `PagedbStorage` backed by the native platform VFS (io_uring on Linux, etc.).
#[cfg(not(target_arch = "wasm32"))]
pub type PagedbStorageDefault = PagedbStorage<DefaultVfs>;

/// `PagedbStorage` backed by an in-memory VFS (tests / ephemeral use).
pub type PagedbStorageMem = PagedbStorage<MemVfs>;

/// `PagedbStorage` backed by the browser OPFS VFS (persistent, wasm32 only).
///
/// Constructed via [`PagedbStorage::open_opfs`](PagedbStorage).
#[cfg(target_arch = "wasm32")]
pub type PagedbStorageOpfs = PagedbStorage<pagedb::vfs::opfs::OpfsVfs>;

/// Build the `OpenOptions` used for all `PagedbStorage` instances.
///
/// `RetainPolicy::Disabled` is selected because Lite does not need
/// point-in-time reads; skipping commit-history tracking shaves latency
/// from every `WriteTxn::commit`. No retained history then holds a freed
/// page, so `secure_delete` wipes it once no reader holds it.
pub(crate) fn lite_open_options(secure_delete: bool) -> OpenOptions {
    OpenOptions::default()
        .with_commit_history_retain(RetainPolicy::Disabled)
        .with_secure_delete(secure_delete)
}

/// pagedb-backed KV storage.
///
/// The inner `Db<V>` lives behind `Arc` for cheap cloning across async methods.
/// No outer `Mutex` is needed: `Db::begin_write` already acquires an internal
/// async mutex (single-writer serialization is enforced by pagedb itself).
pub struct PagedbStorage<V: Vfs + Clone> {
    pub(crate) db: Arc<Db<V>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) snapshot_descriptor: Option<super::snapshot::metadata::SnapshotDescriptor>,
}

// Clone shares the database handle and copies only nonsecret snapshot metadata.
impl<V: Vfs + Clone> Clone for PagedbStorage<V> {
    fn clone(&self) -> Self {
        Self {
            db: Arc::clone(&self.db),
            #[cfg(not(target_arch = "wasm32"))]
            snapshot_descriptor: self.snapshot_descriptor.clone(),
        }
    }
}

impl<V: Vfs + Clone> PagedbStorage<V> {
    /// The write authority of the pagedb handle. Only a writer handle takes
    /// user writes. An observer handle refuses them.
    pub(crate) fn store_access(&self) -> crate::storage::access::StoreAccess {
        if self.db.is_writer() {
            crate::storage::access::StoreAccess::ReadWrite
        } else {
            crate::storage::access::StoreAccess::ReadOnly
        }
    }
}
