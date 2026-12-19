// SPDX-License-Identifier: Apache-2.0

//! Local `$auth.*` session context and RLS policy registry accessors on [`NodeDbLite`].

use crate::auth::{AuthContext, RlsPolicy};
use crate::storage::engine::StorageEngine;

use super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Install the active local [`AuthContext`] used when evaluating `$auth.*`
    /// and `jwt_claim(...)` RLS predicates offline.
    pub fn set_auth_context(&self, ctx: AuthContext) {
        self.auth_context.set(ctx);
    }

    /// Verify `jwt` offline against `jwks_json` (`RS256` or `ES256`) and install
    /// the extracted [`AuthContext`] as the active session context.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_auth_token_with_jwks(
        &self,
        jwt: &str,
        jwks_json: &str,
        expected_issuer: Option<&str>,
        expected_audience: Option<&str>,
        now_unix: i64,
    ) -> Result<AuthContext, crate::error::LiteError> {
        let verifier = crate::auth::OfflineJwksVerifier::from_jwks_json(jwks_json)?;
        let ctx = verifier.verify_token_to_auth_context(
            jwt,
            expected_issuer,
            expected_audience,
            now_unix,
        )?;
        self.auth_context.set(ctx.clone());
        Ok(ctx)
    }

    /// Clear the active local [`AuthContext`]. Any collection with a
    /// registered RLS policy fails closed until a new context is set.
    pub fn clear_auth_context(&self) {
        self.auth_context.clear();
    }

    /// Return a clone of the active local [`AuthContext`], if any.
    pub fn auth_context(&self) -> Option<AuthContext> {
        self.auth_context.get()
    }

    /// Register or replace a local [`RlsPolicy`] (matched by `policy.id`).
    pub fn add_rls_policy(&self, policy: RlsPolicy) {
        self.rls_policies.add(policy);
    }

    /// Remove a local [`RlsPolicy`] by ID. Returns `true` if removed.
    pub fn remove_rls_policy(&self, policy_id: &str) -> bool {
        self.rls_policies.remove(policy_id)
    }

    /// Return a snapshot of all registered local [`RlsPolicy`] definitions.
    pub fn rls_policies(&self) -> Vec<RlsPolicy> {
        self.rls_policies.list()
    }
}
