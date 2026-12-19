// SPDX-License-Identifier: Apache-2.0

//! Local authentication context and RLS policy bindings for WASM.

use wasm_bindgen::prelude::*;

use nodedb_lite::{AuthContext, RlsPolicy};

use crate::dispatch;
use crate::types::NodeDbLiteWasm;

#[wasm_bindgen]
impl NodeDbLiteWasm {
    /// Install the local `AuthContext` from JSON for offline `$auth.*` RLS evaluation.
    #[wasm_bindgen(js_name = "setAuthContext")]
    pub fn set_auth_context(&self, auth_json: &str) -> Result<(), JsError> {
        let ctx: AuthContext =
            sonic_rs::from_str(auth_json).map_err(|e| JsError::new(&e.to_string()))?;
        dispatch!(self, db, {
            db.set_auth_context(ctx);
        });
        Ok(())
    }

    /// Clear the active local `AuthContext`.
    ///
    /// Any collection with a registered RLS policy fails closed until a new
    /// context is installed.
    #[wasm_bindgen(js_name = "clearAuthContext")]
    pub fn clear_auth_context(&self) {
        dispatch!(self, db, {
            db.clear_auth_context();
        });
    }

    /// Register or replace a local `RlsPolicy` from JSON (matched by `id`).
    #[wasm_bindgen(js_name = "setRlsPolicy")]
    pub fn set_rls_policy(&self, policy_json: &str) -> Result<(), JsError> {
        let policy: RlsPolicy =
            sonic_rs::from_str(policy_json).map_err(|e| JsError::new(&e.to_string()))?;
        dispatch!(self, db, {
            db.add_rls_policy(policy);
        });
        Ok(())
    }

    /// Remove a local `RlsPolicy` by ID. Returns `true` if a policy was removed.
    #[wasm_bindgen(js_name = "removeRlsPolicy")]
    pub fn remove_rls_policy(&self, policy_id: &str) -> bool {
        dispatch!(self, db, db.remove_rls_policy(policy_id))
    }
}
