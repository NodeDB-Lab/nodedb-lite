// SPDX-License-Identifier: Apache-2.0

//! The `PagedbStorage` handle, its VFS aliases, and the shared `OpenOptions`.

use std::sync::Arc;

use pagedb::options::{OpenOptions, RetainPolicy};
use pagedb::vfs::Vfs;
use pagedb::vfs::memory::MemVfs;
use pagedb::{Db, ReaderStallPolicy};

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

/// Open-time configuration passed to pagedb when opening a store.
///
/// Both fields are read once when pagedb opens the database; pagedb cannot
/// resize its buffer pool or change `secure_delete` after open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PagedbOpenConfig {
    /// Overwrite freed storage so deleted values do not remain in store files.
    pub secure_delete: bool,
    /// Number of pages held in pagedb's in-memory buffer pool. Must be >= 1.
    pub buffer_pool_pages: usize,
}

impl Default for PagedbOpenConfig {
    fn default() -> Self {
        Self {
            secure_delete: false,
            buffer_pool_pages: 1_024,
        }
    }
}

/// Build the `OpenOptions` used for all `PagedbStorage` instances.
///
/// `RetainPolicy::Disabled` is selected because Lite does not need
/// point-in-time reads; skipping commit-history tracking shaves latency
/// from every `WriteTxn::commit`. No retained history then holds a freed
/// page, so `secure_delete` wipes it once no reader holds it.
pub(crate) fn lite_open_options(cfg: PagedbOpenConfig) -> OpenOptions {
    OpenOptions::default()
        .with_commit_history_retain(RetainPolicy::Disabled)
        .with_secure_delete(cfg.secure_delete)
        .with_buffer_pool_pages(cfg.buffer_pool_pages)
}

/// pagedb-backed KV storage.
///
/// The inner `Db<V>` lives behind `Arc` for cheap cloning across async methods.
/// No outer `Mutex` is needed: `Db::begin_write` already acquires an internal
/// async mutex (single-writer serialization is enforced by pagedb itself).
pub struct PagedbStorage<V: Vfs + Clone> {
    pub(crate) db: Arc<Db<V>>,
    pub(crate) write_failed: Arc<std::sync::atomic::AtomicBool>,
    pub(crate) last_write_error: Arc<std::sync::Mutex<Option<String>>>,
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) snapshot_descriptor: Option<super::snapshot::metadata::SnapshotDescriptor>,
}

// Clone shares the database handle and copies only nonsecret snapshot metadata.
impl<V: Vfs + Clone> Clone for PagedbStorage<V> {
    fn clone(&self) -> Self {
        Self {
            db: Arc::clone(&self.db),
            write_failed: Arc::clone(&self.write_failed),
            last_write_error: Arc::clone(&self.last_write_error),
            #[cfg(not(target_arch = "wasm32"))]
            snapshot_descriptor: self.snapshot_descriptor.clone(),
        }
    }
}

impl<V: Vfs + Clone> PagedbStorage<V> {
    /// Wrap an opened `Db` for Lite use.
    ///
    /// Lite pins non-abortable readers for snapshots.
    /// The default `AbortOldest` policy rejects a commit once those pins hold
    /// more than `reader_stall_threshold_pages` deferred pages.
    /// `Unbounded` lets the free list grow instead, so a pinned reader never fails a writer.
    pub(crate) fn from_db(
        db: Db<V>,
        #[cfg(not(target_arch = "wasm32"))] snapshot_descriptor: Option<
            super::snapshot::metadata::SnapshotDescriptor,
        >,
    ) -> Self {
        db.set_reader_stall_policy(ReaderStallPolicy::Unbounded);
        Self {
            db: Arc::new(db),
            write_failed: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            last_write_error: Arc::new(std::sync::Mutex::new(None)),
            #[cfg(not(target_arch = "wasm32"))]
            snapshot_descriptor,
        }
    }

    pub(crate) fn record_write_result<T>(
        &self,
        result: Result<T, crate::error::LiteError>,
    ) -> Result<T, crate::error::LiteError> {
        use std::sync::atomic::Ordering;
        match &result {
            Ok(_) => {
                if self.write_failed.load(Ordering::Relaxed) {
                    if let Ok(mut slot) = self.last_write_error.lock() {
                        *slot = None;
                    }
                    self.write_failed.store(false, Ordering::Release);
                }
            }
            Err(error) => {
                if let Ok(mut slot) = self.last_write_error.lock() {
                    *slot = Some(error.to_string());
                }
                self.write_failed.store(true, Ordering::Release);
            }
        }
        result
    }

    pub(crate) fn last_write_error_text(&self) -> Option<String> {
        use std::sync::atomic::Ordering;
        if !self.write_failed.load(Ordering::Acquire) {
            return None;
        }
        self.last_write_error.lock().ok().and_then(|s| s.clone())
    }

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
