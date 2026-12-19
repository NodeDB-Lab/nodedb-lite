// SPDX-License-Identifier: Apache-2.0

//! CRDT sync to an Origin server.

#[path = "sync_rls.rs"]
mod sync_rls;
pub use sync_rls::*;

use std::os::raw::c_char;

use nodedb_lite::sync::{SyncConfig, SyncFault, SyncState};
use nodedb_types::sync::shape::ShapeDefinition;
use nodedb_types::sync::wire::{CollectionSchemaRefusal, ShapeSnapshotRefusal};

use crate::error::record_error;
use crate::handle::NodeDbHandle;
use crate::status::{
    NODEDB_ERR_FAILED, NODEDB_ERR_NOT_FOUND, NODEDB_ERR_NULL, NODEDB_ERR_UTF8, NODEDB_OK,
};
use crate::util::{ffi_guard, handle_ref, ptr_to_str, write_c_string};

#[derive(serde::Serialize)]
struct WireVersionMismatchJson {
    client: u16,
    server: u16,
}

#[derive(serde::Serialize)]
enum SyncFaultJson<'a> {
    CollectionRefused {
        collection: &'a str,
        refusal: CollectionSchemaRefusal,
        detail: &'a str,
    },
    ShapeRefused {
        shape_id: &'a str,
        refusal: ShapeSnapshotRefusal,
        detail: &'a str,
    },
    TokenRefreshUnavailable {
        expires_in_secs: u64,
    },
    WireVersion(WireVersionMismatchJson),
}

impl<'a> From<&'a SyncFault> for SyncFaultJson<'a> {
    fn from(fault: &'a SyncFault) -> Self {
        match fault {
            SyncFault::CollectionRefused {
                collection,
                refusal,
                detail,
            } => Self::CollectionRefused {
                collection,
                refusal: *refusal,
                detail,
            },
            SyncFault::ShapeRefused {
                shape_id,
                refusal,
                detail,
            } => Self::ShapeRefused {
                shape_id,
                refusal: *refusal,
                detail,
            },
            SyncFault::TokenRefreshUnavailable { expires_in_secs } => {
                Self::TokenRefreshUnavailable {
                    expires_in_secs: *expires_in_secs,
                }
            }
            SyncFault::WireVersion(mismatch) => Self::WireVersion(WireVersionMismatchJson {
                client: mismatch.client,
                server: mismatch.server,
            }),
        }
    }
}

pub(super) fn c_str_arg<'a>(ptr: *const c_char, name: &str) -> Result<&'a str, i32> {
    if ptr.is_null() {
        record_error(format!("{name} is NULL"));
        return Err(NODEDB_ERR_NULL);
    }
    ptr_to_str(ptr).ok_or_else(|| {
        record_error(format!("{name} is not valid UTF-8"));
        NODEDB_ERR_UTF8
    })
}

pub(crate) fn start_sync_impl(h: &NodeDbHandle, url: &str, jwt: &str) -> i32 {
    let mut config = SyncConfig::new(url, jwt);
    config.client_version = format!("nodedb-lite-ffi/{}", env!("CARGO_PKG_VERSION"));

    // start_sync spawns the loop, so it needs a runtime context.
    let _guard = h.rt.enter();
    match h.db.start_sync(config) {
        Ok(Some(_)) => NODEDB_OK,
        Ok(None) => {
            record_error(
                "sync is already running on this handle: stop it with \
                 nodedb_stop_sync before starting it again",
            );
            NODEDB_ERR_FAILED
        }
        Err(e) => {
            record_error(e);
            NODEDB_ERR_FAILED
        }
    }
}

pub(crate) fn stop_sync_impl(h: &NodeDbHandle) -> i32 {
    if !h.rt.block_on(h.db.stop_sync()) {
        record_error("no sync task is running on this handle");
        return NODEDB_ERR_FAILED;
    }
    NODEDB_OK
}

pub(crate) fn update_sync_token_impl(h: &NodeDbHandle, jwt: &str) -> i32 {
    if jwt.trim().is_empty() {
        record_error("jwt_token must not be empty");
        return NODEDB_ERR_FAILED;
    }
    let Some(client) = h.db.sync_client() else {
        record_error("no sync task is running on this handle");
        return NODEDB_ERR_FAILED;
    };
    h.rt.block_on(client.update_token(jwt));
    NODEDB_OK
}

pub(crate) fn sync_state_code(h: &NodeDbHandle) -> i32 {
    let Some(client) = h.db.sync_client() else {
        return 0;
    };
    match h.rt.block_on(client.state()) {
        SyncState::Disconnected => 0,
        SyncState::Connecting => 1,
        SyncState::Connected => 2,
        SyncState::Reconnecting => 3,
    }
}

pub(crate) fn sync_faults_json(h: &NodeDbHandle) -> Result<String, i32> {
    let Some(client) = h.db.sync_client() else {
        return Ok("[]".to_string());
    };
    let faults = h.rt.block_on(client.sync_faults());
    let dto: Vec<SyncFaultJson<'_>> = faults.iter().map(SyncFaultJson::from).collect();
    sonic_rs::to_string(&dto).map_err(|e| {
        record_error(e);
        NODEDB_ERR_FAILED
    })
}

pub(crate) fn subscribe_shape_impl(h: &NodeDbHandle, shape_json: &str) -> i32 {
    let shape: ShapeDefinition = match sonic_rs::from_str(shape_json) {
        Ok(s) => s,
        Err(e) => {
            record_error(e);
            return NODEDB_ERR_FAILED;
        }
    };
    if shape.shape_id.trim().is_empty() {
        record_error("shape_id must not be empty");
        return NODEDB_ERR_FAILED;
    }
    match h.rt.block_on(h.db.subscribe_shape(shape)) {
        Ok(()) => NODEDB_OK,
        Err(e) => {
            record_error(e);
            NODEDB_ERR_FAILED
        }
    }
}

pub(crate) fn unsubscribe_shape_impl(h: &NodeDbHandle, shape_id: &str) -> i32 {
    if shape_id.trim().is_empty() {
        record_error("shape_id must not be empty");
        return NODEDB_ERR_FAILED;
    }
    match h.rt.block_on(h.db.unsubscribe_shape(shape_id)) {
        Ok(true) => NODEDB_OK,
        Ok(false) => {
            record_error(format!("shape '{shape_id}' is not subscribed"));
            NODEDB_ERR_NOT_FOUND
        }
        Err(e) => {
            record_error(e);
            NODEDB_ERR_FAILED
        }
    }
}

pub(crate) fn set_auth_context_impl(h: &NodeDbHandle, auth_json: &str) -> i32 {
    let ctx: nodedb_lite::AuthContext = match sonic_rs::from_str(auth_json) {
        Ok(ctx) => ctx,
        Err(e) => {
            record_error(e);
            return NODEDB_ERR_FAILED;
        }
    };
    h.db.set_auth_context(ctx);
    NODEDB_OK
}

pub(crate) fn clear_auth_context_impl(h: &NodeDbHandle) -> i32 {
    h.db.clear_auth_context();
    NODEDB_OK
}

/// Start background CRDT sync to an Origin server.
///
/// Connects via WebSocket to the given URL, authenticates with the JWT token,
/// and continuously pushes pending deltas / receives shape updates.
/// Reconnects on its own.
///
/// Returns `NODEDB_OK` on successful launch (sync runs asynchronously), or
/// `NODEDB_ERR_FAILED` when sync is already running on this handle.
///
/// The database owns the task: `nodedb_close` stops it before tearing down
/// the runtime, and `nodedb_stop_sync` stops it on demand.
///
/// # Safety
/// `url` and `jwt_token` must be valid null-terminated UTF-8 strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_start_sync(
    handle: *mut NodeDbHandle,
    url: *const c_char,
    jwt_token: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let url_str = match c_str_arg(url, "url") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        let jwt_str = match c_str_arg(jwt_token, "jwt_token") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        start_sync_impl(&h, url_str, jwt_str)
    })
}

/// Stop background sync started by `nodedb_start_sync`.
///
/// The database handle stays open and usable, and sync can be restarted with
/// a new token. Blocks until the sync task has wound down.
///
/// Returns `NODEDB_OK` if sync was running and was stopped,
/// `NODEDB_ERR_FAILED` if no sync was active, `NODEDB_ERR_NULL` for a NULL
/// handle.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_stop_sync(handle: *mut NodeDbHandle) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        stop_sync_impl(&h)
    })
}

/// Stage a refreshed JWT token on an active sync session.
///
/// Validates that `jwt_token` is non-empty UTF-8 and that background sync is
/// active on `handle`.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `jwt_token` must be a valid null-terminated UTF-8 string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_update_sync_token(
    handle: *mut NodeDbHandle,
    jwt_token: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let jwt_str = match c_str_arg(jwt_token, "jwt_token") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        update_sync_token_impl(&h, jwt_str)
    })
}

/// Read the current sync connection state (`0=Disconnected, 1=Connecting,
/// 2=Connected, 3=Reconnecting`). Writes `0` when no sync client is active.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `out_state` must be a non-null aligned pointer to `i32`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_sync_state(handle: *mut NodeDbHandle, out_state: *mut i32) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        if out_state.is_null() {
            record_error("out_state is NULL");
            return NODEDB_ERR_NULL;
        }
        unsafe { *out_state = sync_state_code(&h) };
        NODEDB_OK
    })
}

/// Read recorded sync faults as a JSON array written to `*out_json`.
///
/// Writes `"[]"` when no sync client is active. Caller frees `*out_json` via
/// `nodedb_free_string`.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `out_json` must be a non-null pointer to `*mut c_char`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_sync_faults(
    handle: *mut NodeDbHandle,
    out_json: *mut *mut c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        if out_json.is_null() {
            record_error("out_json is NULL");
            return NODEDB_ERR_NULL;
        }
        match sync_faults_json(&h) {
            Ok(json) => unsafe { write_c_string(out_json, json) },
            Err(rc) => rc,
        }
    })
}

/// Subscribe to a sync shape defined by `shape_json` (`ShapeDefinition` JSON).
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `shape_json` must be a valid null-terminated UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_sync_subscribe_shape(
    handle: *mut NodeDbHandle,
    shape_json: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let shape_str = match c_str_arg(shape_json, "shape_json") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        subscribe_shape_impl(&h, shape_str)
    })
}

/// Unsubscribe from a sync shape by `shape_id`.
///
/// Returns `NODEDB_OK` if the shape was subscribed and removed, or
/// `NODEDB_ERR_NOT_FOUND` if no such shape was subscribed.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `shape_id` must be a valid null-terminated UTF-8 string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_sync_unsubscribe_shape(
    handle: *mut NodeDbHandle,
    shape_id: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let shape_id_str = match c_str_arg(shape_id, "shape_id") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        unsubscribe_shape_impl(&h, shape_id_str)
    })
}

/// Install the local `AuthContext` used by offline `$auth.*` RLS policies.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `auth_json` must be a valid null-terminated UTF-8 JSON string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_set_auth_context(
    handle: *mut NodeDbHandle,
    auth_json: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let auth_str = match c_str_arg(auth_json, "auth_json") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        set_auth_context_impl(&h, auth_str)
    })
}

/// Clear the local `AuthContext`. Collections with RLS policies fail closed
/// until a new context is installed.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_clear_auth_context(handle: *mut NodeDbHandle) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        clear_auth_context_impl(&h)
    })
}
