// SPDX-License-Identifier: Apache-2.0

//! Database lifetime: open, close, flush, compact.

use std::os::raw::c_char;

use nodedb_lite::{CorruptionPolicy, LiteConfig, NodeDbLite, OpenMode};

use crate::error::record_error;
use crate::handle::{NodeDbHandle, OwnedTempDir};
use crate::handle_registry;
use crate::status::{NODEDB_ERR_FAILED, NODEDB_ERR_NULL, NODEDB_OK};
use crate::util::{ffi_guard, handle_ref, ptr_to_str, resolve_encryption};

/// Shared body of every open entry point.
///
/// Each exported function differs only in the [`LiteConfig`] it builds, so the
/// runtime setup, `:memory:` handling and handle registration live here once.
/// Returns NULL on any failure, matching the C convention of the callers.
/// Every failure records a reason via [`record_error`] so the embedder can
/// distinguish failure modes via `nodedb_last_error`.
fn open_handle(
    path: *const c_char,
    passphrase: *const c_char,
    build_config: impl FnOnce() -> LiteConfig,
) -> *mut NodeDbHandle {
    let path = match ptr_to_str(path) {
        Some(s) => s,
        None => {
            // ptr_to_str returns None for both NULL and non-UTF-8 input;
            // distinguish them so "programming error" is not reported as
            // "bad input".
            if path.is_null() {
                record_error("path is NULL");
            } else {
                record_error("path is not valid UTF-8");
            }
            return std::ptr::null_mut();
        }
    };

    let is_memory = path == ":memory:";
    let enc = match resolve_encryption(passphrase, is_memory) {
        Some(e) => e,
        None => {
            if passphrase.is_null() {
                record_error(
                    "persistent plaintext storage refused: pass a passphrase or an empty \
                     string to opt out explicitly",
                );
            } else {
                record_error("passphrase is not valid UTF-8");
            }
            return std::ptr::null_mut();
        }
    };

    let Some(rt) = create_runtime() else {
        return std::ptr::null_mut();
    };

    let config = build_config();
    if is_memory && !config.open_mode.creates() {
        record_error(
            "a :memory: database never exists before its open: open it with nodedb_open, \
             not as an existing or read-only store",
        );
        return std::ptr::null_mut();
    }

    let (db, tmpdir) = if is_memory {
        let tmp = match OwnedTempDir::new() {
            Some(t) => t,
            None => {
                record_error("failed to create temporary directory for :memory: database");
                return std::ptr::null_mut();
            }
        };
        let db = match rt.block_on(NodeDbLite::open_at_path_with_config(&tmp.0, enc, config)) {
            Ok(db) => db,
            Err(e) => {
                record_error(format!("failed to open in-memory store: {e}"));
                return std::ptr::null_mut();
            }
        };
        (db, Some(tmp))
    } else {
        let db = match rt.block_on(NodeDbLite::open_at_path_with_config(path, enc, config)) {
            Ok(db) => db,
            Err(e) => {
                record_error(format!("failed to open store at {path:?}: {e}"));
                return std::ptr::null_mut();
            }
        };
        (db, None)
    };

    // The background maintenance tasks come from `config` itself, spawned by
    // the constructor inside the `block_on` runtime context.

    handle_registry::insert(NodeDbHandle {
        db,
        rt,
        _tmpdir: tmpdir,
    }) as *mut NodeDbHandle
}

/// Create the runtime shared by open and restore entry points.
pub(crate) fn create_runtime() -> Option<tokio::runtime::Runtime> {
    match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        // Sync connection polling needs more headroom than the default worker stack.
        .thread_stack_size(8 * 1024 * 1024)
        .enable_all()
        .build()
    {
        Ok(rt) => Some(rt),
        Err(e) => {
            record_error(format!("failed to build tokio runtime: {e}"));
            None
        }
    }
}

/// Build a config with an optional memory override, `0` meaning "the default".
pub(crate) fn config_with_memory(memory_mb: u64) -> LiteConfig {
    if memory_mb == 0 {
        LiteConfig::default()
    } else {
        LiteConfig {
            memory_budget: (memory_mb as usize).saturating_mul(1024 * 1024),
            ..LiteConfig::default()
        }
    }
}

/// Open or create a NodeDB-Lite database at the given path.
///
/// Returns an opaque handle on success, NULL on failure.
/// The caller must call `nodedb_close` to free the handle.
///
/// Background flush and compaction start with the database, at the intervals
/// the resolved configuration specifies.
///
/// # Safety
/// - `path` must be a valid null-terminated UTF-8 string.
/// - `passphrase` must be NULL or a valid null-terminated UTF-8 string.
///
/// Encryption convention:
/// - `passphrase` is NULL and `path` is `":memory:"` → `Encryption::Plaintext` (volatile data, safe).
/// - `passphrase` is NULL and `path` is a real path → returns NULL (silent plaintext persistent
///   storage is refused; pass an empty string to opt out explicitly).
/// - `passphrase` is `""` (empty string) → `Encryption::Plaintext` (explicit conscious opt-out).
/// - `passphrase` is a non-empty string → `Encryption::passphrase(passphrase)`.
/// - `passphrase` is non-NULL but invalid UTF-8 → returns NULL.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_open(
    path: *const c_char,
    passphrase: *const c_char,
) -> *mut NodeDbHandle {
    ffi_guard(std::ptr::null_mut(), || {
        open_handle(path, passphrase, LiteConfig::default)
    })
}

/// Open or create a NodeDB-Lite database with an explicit memory budget.
///
/// # Safety
/// - `path` must be a valid null-terminated UTF-8 string.
/// - `passphrase` must be NULL or a valid null-terminated UTF-8 string.
///
/// See `nodedb_open` for the passphrase/encryption convention.
/// `memory_mb` of 0 uses the default memory budget.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_open_with_config(
    path: *const c_char,
    memory_mb: u64,
    passphrase: *const c_char,
) -> *mut NodeDbHandle {
    ffi_guard(std::ptr::null_mut(), || {
        open_handle(path, passphrase, || config_with_memory(memory_mb))
    })
}

/// Open a NodeDB-Lite database, **discarding the store if it cannot be read**.
///
/// Every other open entry point refuses to open a damaged store and leaves it
/// untouched. This one renames it to `{path}.corrupt.{unix_secs}` and returns a
/// handle to a fresh, empty database in its place.
///
/// The returned database contains none of the previous data. Any writes it
/// accepts diverge from the copy set aside, so this is only appropriate when
/// the caller has another source of truth to refill from — an Origin to
/// re-sync, or data that can be regenerated. If unsure, use `nodedb_open`: an
/// open that fails is recoverable, and a store that has been replaced is not.
///
/// # Safety
/// - `path` must be a valid null-terminated UTF-8 string.
/// - `passphrase` must be NULL or a valid null-terminated UTF-8 string.
///
/// See `nodedb_open` for the passphrase/encryption convention.
/// `memory_mb` of 0 uses the default memory budget.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_open_discarding_corrupt_store(
    path: *const c_char,
    memory_mb: u64,
    passphrase: *const c_char,
) -> *mut NodeDbHandle {
    ffi_guard(std::ptr::null_mut(), || {
        open_handle(path, passphrase, || LiteConfig {
            corruption_policy: CorruptionPolicy::DiscardStoreAndRecreate,
            ..config_with_memory(memory_mb)
        })
    })
}

/// Open an existing NodeDB-Lite database for reads and writes.
///
/// A missing store returns NULL, and `nodedb_last_error` names the path.
/// That open creates nothing: no directory, no file, no salt sidecar.
/// `":memory:"` is refused, because an in-memory store never exists before
/// its open.
///
/// # Safety
/// - `path` must be a valid null-terminated UTF-8 string.
/// - `passphrase` must be NULL or a valid null-terminated UTF-8 string.
///
/// See `nodedb_open` for the passphrase/encryption convention.
/// `memory_mb` of 0 uses the default memory budget.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_open_existing(
    path: *const c_char,
    memory_mb: u64,
    passphrase: *const c_char,
) -> *mut NodeDbHandle {
    ffi_guard(std::ptr::null_mut(), || {
        open_handle(path, passphrase, || LiteConfig {
            open_mode: OpenMode::OpenExisting,
            ..config_with_memory(memory_mb)
        })
    })
}

/// Open an existing NodeDB-Lite database for reads only.
///
/// The open writes nothing to the store, and a writer in this process or
/// another can keep the store open. The view is fixed at open. No background
/// flush, compaction or sync starts. Every write call on the handle fails,
/// and `nodedb_last_error` reports the database as read-only. A missing store
/// returns NULL and creates nothing. `":memory:"` is refused.
///
/// # Safety
/// - `path` must be a valid null-terminated UTF-8 string.
/// - `passphrase` must be NULL or a valid null-terminated UTF-8 string.
///
/// See `nodedb_open` for the passphrase/encryption convention.
/// `memory_mb` of 0 uses the default memory budget.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_open_read_only(
    path: *const c_char,
    memory_mb: u64,
    passphrase: *const c_char,
) -> *mut NodeDbHandle {
    ffi_guard(std::ptr::null_mut(), || {
        open_handle(path, passphrase, || LiteConfig {
            open_mode: OpenMode::ReadOnly,
            ..config_with_memory(memory_mb)
        })
    })
}

/// Close a NodeDB-Lite database and free the handle.
///
/// Blocks until the database's background tasks have stopped, so it can take
/// up to a few seconds when sync is mid-connect. Call it off the UI thread.
///
/// # Safety
/// `handle` must be a token returned by `nodedb_open`, or NULL/0 (no-op).
/// The token is a `u64` id packed into a pointer-width integer; it is never
/// dereferenced as a raw pointer.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_close(handle: *mut NodeDbHandle) {
    ffi_guard((), || {
        // handle is an opaque id token, not a real pointer — never dereference it.
        handle_registry::remove(handle as u64);
    })
}

/// Flush all in-memory state to disk.
///
/// # Safety
/// `handle` must be a valid pointer returned by `nodedb_open`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_flush(handle: *mut NodeDbHandle) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            return NODEDB_ERR_NULL;
        };
        match h.rt.block_on(h.db.flush()) {
            Ok(()) => NODEDB_OK,
            Err(e) => {
                record_error(e);
                NODEDB_ERR_FAILED
            }
        }
    })
}

/// Compact the backing store, reclaiming dead pages and truncating the file to
/// bound on-disk growth.
///
/// The three `out_*` pointers receive the compaction outcome; any of them may
/// be NULL to ignore that field. On error they are left untouched.
///
/// Returns `NODEDB_OK` on success, `NODEDB_ERR_NULL` if `handle` is NULL, or
/// `NODEDB_ERR_FAILED` on a compaction error.
///
/// # Safety
/// `handle` must be a valid pointer returned by `nodedb_open`. Each non-NULL
/// `out_*` pointer must be writable and correctly aligned.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_compact(
    handle: *mut NodeDbHandle,
    out_reclaimed_pages: *mut u64,
    out_segments_repacked: *mut u32,
    out_file_bytes_freed: *mut u64,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            return NODEDB_ERR_NULL;
        };
        match h.rt.block_on(h.db.compact()) {
            Ok(outcome) => {
                if !out_reclaimed_pages.is_null() {
                    unsafe { *out_reclaimed_pages = outcome.reclaimed_pages };
                }
                if !out_segments_repacked.is_null() {
                    unsafe { *out_segments_repacked = outcome.segments_repacked };
                }
                if !out_file_bytes_freed.is_null() {
                    unsafe { *out_file_bytes_freed = outcome.file_bytes_freed };
                }
                NODEDB_OK
            }
            Err(e) => {
                record_error(e);
                NODEDB_ERR_FAILED
            }
        }
    })
}
