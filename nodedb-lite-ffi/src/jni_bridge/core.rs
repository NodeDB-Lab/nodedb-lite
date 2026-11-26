//! JNI bridge — Kotlin/Android native method implementations.
//!
//! Uses jni 0.21 API (stable, widely used in Android Rust projects).
//!
//! ## JNI local-reference ownership
//! `JString::into_raw()` (and similar `JObject`-wrapping types) returns a JNI
//! local reference as the native method's return value. Returning that raw
//! handle directly from the `extern "system"` fn is the correct, safe pattern
//! — the JVM takes ownership on return. These raw handles must NOT be stored
//! for use after the method returns; promoting them to global refs would leak.

use jni::JNIEnv;
use jni::objects::JFloatArray;
use jni::objects::{JClass, JObject, JString};
use jni::sys::{jint, jlong, jstring};

use std::os::raw::c_char;
use std::sync::Arc;

use super::super::{NODEDB_ERR_FAILED, NODEDB_OK, NodeDbHandle, ffi_guard};
use crate::error::record_error;

/// Look up the handle for an opaque token returned by `nativeOpen`.
///
/// Returns a cloned `Arc` — the handle stays alive for the duration of the
/// call even if `nativeClose` is called concurrently from another thread.
/// Token 0 and unknown tokens both return `None`.
pub(super) fn get_handle(ptr: jlong) -> Option<Arc<NodeDbHandle>> {
    crate::handle_registry::get(ptr as u64)
}

/// Convert the JNI arguments of an open call and run `open` on them.
///
/// `passphrase` is a nullable `JString`. It becomes a NULL pointer when the
/// JVM passed null, the same convention `nodedb_open` takes. Returns 0 on
/// any error, with the reason recorded for `nativeLastError`.
fn open_with(
    env: &mut JNIEnv,
    path: &JString,
    passphrase: &JString,
    open: impl FnOnce(*const c_char, *const c_char) -> *mut NodeDbHandle,
) -> jlong {
    let path: String = match env.get_string(path) {
        Ok(s) => s.into(),
        Err(_) => {
            let _ = env.exception_clear();
            return 0;
        }
    };
    let path_c = match std::ffi::CString::new(path) {
        Ok(c) => c,
        Err(_) => {
            record_error("path contains an interior NUL byte");
            return 0;
        }
    };

    let passphrase_cstring: Option<std::ffi::CString> = if passphrase.is_null() {
        None
    } else {
        let s: String = match env.get_string(passphrase) {
            Ok(s) => s.into(),
            Err(_) => {
                let _ = env.exception_clear();
                return 0;
            }
        };
        match std::ffi::CString::new(s) {
            Ok(c) => Some(c),
            Err(_) => {
                record_error("passphrase contains an interior NUL byte");
                return 0;
            }
        }
    };
    let passphrase_ptr = passphrase_cstring
        .as_ref()
        .map_or(std::ptr::null(), |c| c.as_ptr());

    open(path_c.as_ptr(), passphrase_ptr) as jlong
}

/// Open or create a database. `passphrase` is nullable.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_00024Companion_nativeOpen(
    mut env: JNIEnv,
    _class: JClass,
    path: JString,
    passphrase: JString,
) -> jlong {
    ffi_guard(0, || {
        open_with(&mut env, &path, &passphrase, |path, passphrase| unsafe {
            super::super::nodedb_open(path, passphrase)
        })
    })
}

/// Open an existing database for reads and writes. A missing store returns 0
/// and creates nothing. `passphrase` is nullable.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_00024Companion_nativeOpenExisting(
    mut env: JNIEnv,
    _class: JClass,
    path: JString,
    passphrase: JString,
) -> jlong {
    ffi_guard(0, || {
        open_with(&mut env, &path, &passphrase, |path, passphrase| unsafe {
            super::super::nodedb_open_existing(path, 0, passphrase)
        })
    })
}

/// Open an existing database for reads only. A missing store returns 0 and
/// creates nothing. `passphrase` is nullable.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_00024Companion_nativeOpenReadOnly(
    mut env: JNIEnv,
    _class: JClass,
    path: JString,
    passphrase: JString,
) -> jlong {
    ffi_guard(0, || {
        open_with(&mut env, &path, &passphrase, |path, passphrase| unsafe {
            super::super::nodedb_open_read_only(path, 0, passphrase)
        })
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeClose(
    _env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) {
    ffi_guard((), || {
        if handle != 0 {
            unsafe { super::super::nodedb_close(handle as *mut NodeDbHandle) };
        }
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeFlush(
    _env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            return NODEDB_ERR_FAILED;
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

/// Compact the backing store, returning the number of bytes truncated from the
/// backing file, or `-1` on error (a null handle or a compaction failure).
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeCompact(
    _env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) -> jlong {
    ffi_guard(-1, || {
        let Some(h) = get_handle(handle) else {
            return -1;
        };
        match h.rt.block_on(h.db.compact()) {
            Ok(outcome) => i64::try_from(outcome.file_bytes_freed).unwrap_or(i64::MAX),
            Err(e) => {
                record_error(e);
                -1
            }
        }
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeVectorInsert(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    collection: JString,
    id: JString,
    embedding: JFloatArray,
    _dim: jint,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            return NODEDB_ERR_FAILED;
        };
        let collection: String = match env.get_string(&collection) {
            Ok(s) => s.into(),
            Err(_) => {
                let _ = env.exception_clear();
                return NODEDB_ERR_FAILED;
            }
        };
        let id: String = match env.get_string(&id) {
            Ok(s) => s.into(),
            Err(_) => {
                let _ = env.exception_clear();
                return NODEDB_ERR_FAILED;
            }
        };

        let len = match env.get_array_length(&embedding) {
            Ok(l) => l as usize,
            Err(_) => {
                let _ = env.exception_clear();
                return NODEDB_ERR_FAILED;
            }
        };
        let mut buf = vec![0.0f32; len];
        if env.get_float_array_region(&embedding, 0, &mut buf).is_err() {
            let _ = env.exception_clear();
            return NODEDB_ERR_FAILED;
        }

        use nodedb_client::NodeDb;
        match h
            .rt
            .block_on(h.db.vector_insert(&collection, &id, &buf, None))
        {
            Ok(()) => NODEDB_OK,
            Err(e) => {
                record_error(e);
                NODEDB_ERR_FAILED
            }
        }
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeVectorSearch(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    collection: JString,
    query: JFloatArray,
    _dim: jint,
    k: jint,
) -> jstring {
    ffi_guard(std::ptr::null_mut(), || {
        let h = match get_handle(handle) {
            Some(h) => h,
            None => return std::ptr::null_mut(),
        };
        let collection: String = match env.get_string(&collection) {
            Ok(s) => s.into(),
            Err(_) => {
                let _ = env.exception_clear();
                return std::ptr::null_mut();
            }
        };
        let len = match env.get_array_length(&query) {
            Ok(l) => l as usize,
            Err(_) => {
                let _ = env.exception_clear();
                return std::ptr::null_mut();
            }
        };
        let mut buf = vec![0.0f32; len];
        if env.get_float_array_region(&query, 0, &mut buf).is_err() {
            let _ = env.exception_clear();
            return std::ptr::null_mut();
        }

        use nodedb_client::NodeDb;
        let results =
            match h
                .rt
                .block_on(h.db.vector_search(&collection, &buf, k as usize, None, None))
            {
                Ok(r) => r,
                Err(e) => {
                    record_error(e);
                    return std::ptr::null_mut();
                }
            };

        let json: Vec<serde_json::Value> = results
            .iter()
            .map(|r| serde_json::json!({"id": r.id, "distance": r.distance}))
            .collect();
        let json_str = serde_json::to_string(&json).unwrap_or_else(|_| "[]".into());

        match env.new_string(&json_str) {
            Ok(s) => s.into_raw(),
            Err(_) => {
                let _ = env.exception_clear();
                std::ptr::null_mut()
            }
        }
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeVectorDelete(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    collection: JString,
    id: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            return NODEDB_ERR_FAILED;
        };
        let collection: String = match env.get_string(&collection) {
            Ok(s) => s.into(),
            Err(_) => {
                let _ = env.exception_clear();
                return NODEDB_ERR_FAILED;
            }
        };
        let id: String = match env.get_string(&id) {
            Ok(s) => s.into(),
            Err(_) => {
                let _ = env.exception_clear();
                return NODEDB_ERR_FAILED;
            }
        };
        use nodedb_client::NodeDb;
        match h.rt.block_on(h.db.vector_delete(&collection, &id)) {
            Ok(()) => NODEDB_OK,
            Err(e) => {
                record_error(e);
                NODEDB_ERR_FAILED
            }
        }
    })
}

/// Return the message for the most recent failure on this thread, or null when
/// none is recorded.
///
/// Static (Companion) because open failures return no handle, and the error
/// slot is thread-local rather than per-handle. Read it on the same thread that
/// made the failing call, before that thread makes another one — the next call
/// clears the slot.
#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_00024Companion_nativeLastError(
    env: JNIEnv,
    _class: JClass,
) -> jstring {
    // Keep the slot: this reads the error, it does not start an operation.
    crate::util::ffi_guard_keep_error(std::ptr::null_mut(), || {
        let Some(msg) = crate::error::last_error_message() else {
            return std::ptr::null_mut();
        };
        match env.new_string(&msg) {
            Ok(s) => s.into_raw(),
            Err(_) => {
                let _ = env.exception_clear();
                std::ptr::null_mut()
            }
        }
    })
}
