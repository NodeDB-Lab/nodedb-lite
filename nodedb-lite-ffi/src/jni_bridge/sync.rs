// SPDX-License-Identifier: Apache-2.0

//! JNI entry points for CRDT sync lifecycle, status, and shape subscriptions.

use jni::JNIEnv;
use jni::objects::{JObject, JString};
use jni::sys::{jint, jlong, jstring};

use super::core::get_handle;
use crate::error::record_error;
use crate::sync::{
    clear_auth_context_impl, remove_rls_policy_impl, set_auth_context_impl, set_rls_policy_impl,
    start_sync_impl, stop_sync_impl, subscribe_shape_impl, sync_faults_json, sync_state_code,
    unsubscribe_shape_impl, update_sync_token_impl,
};
use crate::{NODEDB_ERR_FAILED, NODEDB_ERR_NULL, ffi_guard};

fn read_jstring(env: &mut JNIEnv, s: &JString, name: &str) -> Result<String, i32> {
    if s.is_null() {
        record_error(format!("{name} is null"));
        return Err(NODEDB_ERR_NULL);
    }
    match env.get_string(s) {
        Ok(js) => Ok(js.into()),
        Err(e) => {
            let _ = env.exception_clear();
            record_error(format!("{name}: {e}"));
            Err(NODEDB_ERR_FAILED)
        }
    }
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeStartSync(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    url: JString,
    jwt_token: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let url_str = match read_jstring(&mut env, &url, "url") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        let jwt_str = match read_jstring(&mut env, &jwt_token, "jwt_token") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        start_sync_impl(&h, &url_str, &jwt_str)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeStopSync(
    _env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        stop_sync_impl(&h)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeUpdateSyncToken(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    jwt_token: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let jwt_str = match read_jstring(&mut env, &jwt_token, "jwt_token") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        update_sync_token_impl(&h, &jwt_str)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeSyncState(
    _env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        sync_state_code(&h)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeSyncFaults(
    env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) -> jstring {
    ffi_guard(std::ptr::null_mut(), || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return std::ptr::null_mut();
        };
        let json = match sync_faults_json(&h) {
            Ok(s) => s,
            Err(_) => return std::ptr::null_mut(),
        };
        match env.new_string(&json) {
            Ok(s) => s.into_raw(),
            Err(e) => {
                let _ = env.exception_clear();
                record_error(format!("syncFaults: {e}"));
                std::ptr::null_mut()
            }
        }
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeSyncSubscribeShape(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    shape_json: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let shape_str = match read_jstring(&mut env, &shape_json, "shape_json") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        subscribe_shape_impl(&h, &shape_str)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeSyncUnsubscribeShape(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    shape_id: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let shape_id_str = match read_jstring(&mut env, &shape_id, "shape_id") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        unsubscribe_shape_impl(&h, &shape_id_str)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeSetAuthContext(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    auth_json: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let auth_str = match read_jstring(&mut env, &auth_json, "auth_json") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        set_auth_context_impl(&h, &auth_str)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeClearAuthContext(
    _env: JNIEnv,
    _obj: JObject,
    handle: jlong,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        clear_auth_context_impl(&h)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeSetRlsPolicy(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    collection: JString,
    policy_json: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let collection_str = match read_jstring(&mut env, &collection, "collection") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        let policy_str = match read_jstring(&mut env, &policy_json, "policy_json") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        set_rls_policy_impl(&h, &collection_str, &policy_str)
    })
}

#[unsafe(no_mangle)]
pub extern "system" fn Java_com_nodedb_lite_NodeDbLite_nativeRemoveRlsPolicy(
    mut env: JNIEnv,
    _obj: JObject,
    handle: jlong,
    collection: JString,
) -> jint {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = get_handle(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let collection_str = match read_jstring(&mut env, &collection, "collection") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        remove_rls_policy_impl(&h, &collection_str)
    })
}
