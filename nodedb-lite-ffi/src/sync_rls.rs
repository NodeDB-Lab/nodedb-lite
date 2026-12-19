// SPDX-License-Identifier: Apache-2.0

//! Local RLS policy registration and removal bindings for the C FFI and JNI.

use std::os::raw::c_char;

use nodedb_lite::{RlsOp, RlsPolicy};

use super::c_str_arg;
use crate::error::record_error;
use crate::handle::NodeDbHandle;
use crate::status::{NODEDB_ERR_FAILED, NODEDB_ERR_NOT_FOUND, NODEDB_ERR_NULL, NODEDB_OK};
use crate::util::{ffi_guard, handle_ref};

#[derive(serde::Deserialize)]
struct FfiRlsPolicyInput {
    #[serde(default)]
    id: Option<String>,
    #[serde(default)]
    collection: Option<String>,
    #[serde(default)]
    ops: Option<Vec<RlsOp>>,
    #[serde(default)]
    using_expr: Option<String>,
    #[serde(default)]
    with_check_expr: Option<String>,
}

pub(crate) fn set_rls_policy_impl(h: &NodeDbHandle, collection: &str, policy_json: &str) -> i32 {
    if collection.trim().is_empty() {
        record_error("collection must not be empty");
        return NODEDB_ERR_FAILED;
    }
    let input: FfiRlsPolicyInput = match sonic_rs::from_str(policy_json) {
        Ok(input) => input,
        Err(e) => {
            record_error(e);
            return NODEDB_ERR_FAILED;
        }
    };
    if let Some(json_col) = &input.collection
        && !json_col.is_empty()
        && json_col != collection
    {
        record_error(format!(
            "RLS policy collection '{json_col}' does not match '{collection}'"
        ));
        return NODEDB_ERR_FAILED;
    }
    let id = match input.id {
        Some(id) if id.trim().is_empty() => {
            record_error("RLS policy id must not be empty");
            return NODEDB_ERR_FAILED;
        }
        Some(id) => id,
        None => collection.to_owned(),
    };
    let ops = input.ops.unwrap_or_else(|| vec![RlsOp::All]);
    let policy = RlsPolicy::for_ops(
        id,
        collection.to_owned(),
        ops,
        input.using_expr,
        input.with_check_expr,
    );
    h.db.add_rls_policy(policy);
    NODEDB_OK
}

pub(crate) fn remove_rls_policy_impl(h: &NodeDbHandle, collection: &str) -> i32 {
    if collection.trim().is_empty() {
        record_error("collection must not be empty");
        return NODEDB_ERR_FAILED;
    }
    let mut removed = h.db.remove_rls_policy(collection);
    let matching_ids: Vec<String> =
        h.db.rls_policies()
            .into_iter()
            .filter(|p| p.collection == collection)
            .map(|p| p.id)
            .collect();
    for id in matching_ids {
        removed |= h.db.remove_rls_policy(&id);
    }
    if removed {
        NODEDB_OK
    } else {
        record_error(format!("no RLS policy found for '{collection}'"));
        NODEDB_ERR_NOT_FOUND
    }
}

/// Register or replace a local `RlsPolicy` on `collection` from JSON.
///
/// Matches `nodedb-lite-wasm`'s `setRlsPolicy`: accepts full `RlsPolicy` JSON
/// (or a policy JSON omitting `id`/`collection`/`ops`, which default to
/// `collection`, `collection`, and `["all"]`). Rejects a non-empty JSON
/// `collection` that disagrees with `collection`.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `collection` and `policy_json` must be valid null-terminated UTF-8 strings.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_set_rls_policy(
    handle: *mut NodeDbHandle,
    collection: *const c_char,
    policy_json: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let collection_str = match c_str_arg(collection, "collection") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        let policy_str = match c_str_arg(policy_json, "policy_json") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        set_rls_policy_impl(&h, collection_str, policy_str)
    })
}

/// Remove local `RlsPolicy` entries matching `collection` (or policy ID).
///
/// Returns `NODEDB_OK` if at least one policy was removed, or
/// `NODEDB_ERR_NOT_FOUND` if none matched.
///
/// # Safety
/// `handle` must be a valid handle returned by `nodedb_open`.
/// `collection` must be a valid null-terminated UTF-8 string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nodedb_remove_rls_policy(
    handle: *mut NodeDbHandle,
    collection: *const c_char,
) -> i32 {
    ffi_guard(NODEDB_ERR_FAILED, || {
        let Some(h) = handle_ref(handle) else {
            record_error("handle is NULL or closed");
            return NODEDB_ERR_NULL;
        };
        let collection_str = match c_str_arg(collection, "collection") {
            Ok(s) => s,
            Err(rc) => return rc,
        };
        remove_rls_policy_impl(&h, collection_str)
    })
}
