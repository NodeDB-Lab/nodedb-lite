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

    /// Configure TTL and offline stale-grace durations for the cached JWKS verifier.
    ///
    /// Preserves any already-cached keys while updating `ttl_secs` (clamped to
    /// `>= 1`) and `stale_grace_secs` (clamped to `>= 0`).
    #[cfg(not(target_arch = "wasm32"))]
    pub fn configure_jwks_cache(&self, ttl_secs: i64, stale_grace_secs: i64) {
        use crate::nodedb::lock_ext::LockExt;

        self.jwks_cache
            .lock_or_recover()
            .configure(ttl_secs, stale_grace_secs);
    }

    /// Validate and atomically replace cached JWKS keys from `jwks_json`.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn refresh_jwks_json(
        &self,
        jwks_json: &str,
        now_unix: i64,
    ) -> Result<(), crate::error::LiteError> {
        use crate::nodedb::lock_ext::LockExt;

        self.jwks_cache
            .lock_or_recover()
            .update_from_jwks_json(jwks_json, now_unix)
    }

    /// Returns `true` when the cached JWKS is empty or past its TTL.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn jwks_needs_refresh(&self, now_unix: i64) -> bool {
        use crate::nodedb::lock_ext::LockExt;

        self.jwks_cache.lock_or_recover().needs_refresh(now_unix)
    }

    /// Verify `jwt` against the cached JWKS verifier and install the resulting
    /// [`AuthContext`] as the active session context.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_auth_token_from_cached_jwks(
        &self,
        jwt: &str,
        expected_issuer: Option<&str>,
        expected_audience: Option<&str>,
        now_unix: i64,
    ) -> Result<AuthContext, crate::error::LiteError> {
        use crate::nodedb::lock_ext::LockExt;

        let ctx = {
            let cache = self.jwks_cache.lock_or_recover();
            cache.verify_token_to_auth_context(jwt, expected_issuer, expected_audience, now_unix)?
        };
        self.auth_context.set(ctx.clone());
        Ok(ctx)
    }

    /// Verify `jwt` using the cached JWKS verifier, refreshing via `fetcher` on
    /// TTL expiry or unknown `kid` rotation, and install the resulting [`AuthContext`].
    ///
    /// Releases the `jwks_cache` lock before invoking `fetcher` or installing
    /// `auth_context` so remote I/O never blocks other readers.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn set_auth_token_with_jwks_refresh<F: crate::auth::JwksFetcher>(
        &self,
        jwt: &str,
        jwks_url: &str,
        fetcher: &F,
        expected_issuer: Option<&str>,
        expected_audience: Option<&str>,
        now_unix: i64,
    ) -> Result<AuthContext, crate::error::LiteError> {
        use crate::auth::jwks_cache::{fetch_jwks_payload, is_unknown_kid_error};
        use crate::nodedb::lock_ext::LockExt;

        let needs_refresh = self.jwks_cache.lock_or_recover().needs_refresh(now_unix);
        let mut refreshed = false;
        if needs_refresh {
            refreshed = true;
            let fetched = fetch_jwks_payload(jwks_url, fetcher);
            let mut cache = self.jwks_cache.lock_or_recover();
            match fetched {
                Ok(body) => {
                    let _ = cache.update_from_jwks_json(&body, now_unix);
                }
                Err(err) => cache.record_error(err.to_string()),
            }
        }

        let first = {
            let cache = self.jwks_cache.lock_or_recover();
            cache.verify_token_to_auth_context(jwt, expected_issuer, expected_audience, now_unix)
        };

        let ctx = match first {
            Ok(ctx) => ctx,
            Err(err) if !refreshed && is_unknown_kid_error(&err) => {
                let fetched = fetch_jwks_payload(jwks_url, fetcher);
                let mut cache = self.jwks_cache.lock_or_recover();
                match fetched {
                    Ok(body) if cache.update_from_jwks_json(&body, now_unix).is_ok() => cache
                        .verify_token_to_auth_context(
                            jwt,
                            expected_issuer,
                            expected_audience,
                            now_unix,
                        )?,
                    Ok(_) => return Err(err),
                    Err(fetch_err) => {
                        cache.record_error(fetch_err.to_string());
                        return Err(err);
                    }
                }
            }
            Err(err) => return Err(err),
        };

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
