// SPDX-License-Identifier: Apache-2.0

//! Online/offline JWKS cache with TTL expiry, stale-grace fallback, and key-rotation refresh.

use crate::error::LiteError;

use super::context::AuthContext;
use super::jwks::OfflineJwksVerifier;

/// Default time-to-live for cached JWKS keys (5 minutes).
pub const DEFAULT_JWKS_TTL_SECS: i64 = 300;
/// Default offline grace period past TTL before cached keys fail closed (24 hours).
pub const DEFAULT_JWKS_STALE_GRACE_SECS: i64 = 86_400;
/// Maximum permitted JWKS JSON payload size (256 KiB).
pub const MAX_JWKS_RESPONSE_BYTES: usize = 256 * 1024;

/// Transport abstraction for fetching a JWKS JSON document from a remote URL.
pub trait JwksFetcher: Send + Sync {
    /// Fetch the raw JWKS JSON payload at `url`.
    fn fetch_jwks_json(&self, url: &str) -> Result<String, LiteError>;
}

/// Cached [`OfflineJwksVerifier`] with TTL refresh and offline stale-grace semantics.
///
/// Failed refreshes never discard previously valid keys; the last error is
/// retained in [`Self::last_error`] until a subsequent refresh succeeds.
#[derive(Debug, Clone)]
pub struct JwksCache {
    verifier: Option<OfflineJwksVerifier>,
    fetched_at_secs: Option<i64>,
    ttl_secs: i64,
    stale_grace_secs: i64,
    last_error: Option<String>,
}

impl Default for JwksCache {
    fn default() -> Self {
        Self::new(DEFAULT_JWKS_TTL_SECS, DEFAULT_JWKS_STALE_GRACE_SECS)
    }
}

impl JwksCache {
    /// Create an empty cache with `ttl_secs` (clamped to `>= 1`) and
    /// `stale_grace_secs` (clamped to `>= 0`).
    pub fn new(ttl_secs: i64, stale_grace_secs: i64) -> Self {
        Self {
            verifier: None,
            fetched_at_secs: None,
            ttl_secs: ttl_secs.max(1),
            stale_grace_secs: stale_grace_secs.max(0),
            last_error: None,
        }
    }

    /// Update TTL and stale-grace settings in place (clamping to `ttl >= 1`,
    /// `stale_grace >= 0`) without discarding already-cached keys.
    pub fn configure(&mut self, ttl_secs: i64, stale_grace_secs: i64) {
        self.ttl_secs = ttl_secs.max(1);
        self.stale_grace_secs = stale_grace_secs.max(0);
    }

    /// Returns `true` when no JWKS has been loaded or `now_unix - fetched >= ttl_secs`.
    pub fn is_expired(&self, now_unix: i64) -> bool {
        self.fetched_at_secs
            .is_none_or(|fetched| now_unix.saturating_sub(fetched) >= self.ttl_secs)
    }

    /// Returns `true` when a JWKS is loaded and `now_unix - fetched < ttl_secs + stale_grace_secs`.
    pub fn is_within_grace(&self, now_unix: i64) -> bool {
        self.fetched_at_secs.is_some_and(|fetched| {
            now_unix.saturating_sub(fetched) < self.ttl_secs.saturating_add(self.stale_grace_secs)
        })
    }

    /// Returns `true` when callers should attempt a refresh from the IdP.
    pub fn needs_refresh(&self, now_unix: i64) -> bool {
        self.is_expired(now_unix)
    }

    /// Return the error message from the most recent failed refresh, if any.
    pub fn last_error(&self) -> Option<&str> {
        self.last_error.as_deref()
    }

    /// Return the Unix timestamp (seconds) of the last successful JWKS load, if any.
    pub fn fetched_at_secs(&self) -> Option<i64> {
        self.fetched_at_secs
    }

    /// Validate and atomically replace cached keys from a JWKS JSON document.
    ///
    /// On error, the previous verifier and `fetched_at_secs` are preserved and
    /// `last_error` records the failure.
    pub fn update_from_jwks_json(
        &mut self,
        jwks_json: &str,
        now_unix: i64,
    ) -> Result<(), LiteError> {
        if jwks_json.len() > MAX_JWKS_RESPONSE_BYTES {
            let err = LiteError::BadRequest {
                detail: format!(
                    "JWKS response size {} exceeds maximum of {MAX_JWKS_RESPONSE_BYTES} bytes",
                    jwks_json.len()
                ),
            };
            self.last_error = Some(err.to_string());
            return Err(err);
        }

        match OfflineJwksVerifier::from_jwks_json(jwks_json) {
            Ok(verifier) => {
                self.verifier = Some(verifier);
                self.fetched_at_secs = Some(now_unix);
                self.last_error = None;
                Ok(())
            }
            Err(err) => {
                self.last_error = Some(err.to_string());
                Err(err)
            }
        }
    }

    /// Verify `jwt` against cached keys if loaded and within the stale-grace window.
    ///
    /// Fails closed with [`LiteError::AuthorizationDenied`] when the cache is
    /// empty or past `ttl_secs + stale_grace_secs`.
    pub fn verify_token_to_auth_context(
        &self,
        jwt: &str,
        expected_issuer: Option<&str>,
        expected_audience: Option<&str>,
        now_unix: i64,
    ) -> Result<AuthContext, LiteError> {
        let Some(verifier) = self.verifier.as_ref() else {
            return Err(LiteError::AuthorizationDenied {
                resource: "JWKS cache is empty".into(),
            });
        };
        if !self.is_within_grace(now_unix) {
            return Err(LiteError::AuthorizationDenied {
                resource: "cached JWKS has exceeded stale grace window".into(),
            });
        }
        verifier.verify_token_to_auth_context(jwt, expected_issuer, expected_audience, now_unix)
    }

    /// Record an external refresh failure without disturbing cached keys.
    pub(crate) fn record_error(&mut self, msg: String) {
        self.last_error = Some(msg);
    }

    /// Validate `jwks_url`, fetch the JWKS payload via `fetcher`, enforce
    /// [`MAX_JWKS_RESPONSE_BYTES`], and atomically update the cache.
    pub fn refresh_from_fetcher<F: JwksFetcher>(
        &mut self,
        jwks_url: &str,
        fetcher: &F,
        now_unix: i64,
    ) -> Result<(), LiteError> {
        let body = match fetch_jwks_payload(jwks_url, fetcher) {
            Ok(body) => body,
            Err(err) => {
                self.record_error(err.to_string());
                return Err(err);
            }
        };
        self.update_from_jwks_json(&body, now_unix)
    }

    /// Verify `jwt`, refreshing via `fetcher` when TTL has expired or on a
    /// single unknown-`kid` key rotation miss.
    ///
    /// If a TTL-triggered refresh fails while cached keys are still within the
    /// stale-grace window, verification falls back to the cached keys.
    pub fn verify_with_refresh<F: JwksFetcher>(
        &mut self,
        jwt: &str,
        jwks_url: &str,
        fetcher: &F,
        expected_issuer: Option<&str>,
        expected_audience: Option<&str>,
        now_unix: i64,
    ) -> Result<AuthContext, LiteError> {
        let mut refreshed = false;
        if self.needs_refresh(now_unix) {
            refreshed = true;
            let _ = self.refresh_from_fetcher(jwks_url, fetcher, now_unix);
        }

        match self.verify_token_to_auth_context(jwt, expected_issuer, expected_audience, now_unix) {
            Ok(ctx) => Ok(ctx),
            Err(err) if !refreshed && is_unknown_kid_error(&err) => {
                if self
                    .refresh_from_fetcher(jwks_url, fetcher, now_unix)
                    .is_ok()
                {
                    return self.verify_token_to_auth_context(
                        jwt,
                        expected_issuer,
                        expected_audience,
                        now_unix,
                    );
                }
                Err(err)
            }
            Err(err) => Err(err),
        }
    }
}

/// Validate that a JWKS endpoint URL uses `https://` (or loopback `http://`
/// only when `allow_loopback_http` is `true`) and contains no whitespace,
/// control characters, or embedded credentials.
pub fn validate_jwks_url(url: &str, allow_loopback_http: bool) -> Result<(), LiteError> {
    if url.is_empty() {
        return Err(bad_url("JWKS URL must not be empty"));
    }
    if url.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(bad_url(
            "JWKS URL must not contain whitespace or control characters",
        ));
    }

    let Some((scheme, rest)) = url.split_once("://") else {
        return Err(bad_url("JWKS URL must include a scheme"));
    };
    let is_http = if scheme.eq_ignore_ascii_case("https") {
        false
    } else if scheme.eq_ignore_ascii_case("http") {
        true
    } else {
        return Err(bad_url("JWKS URL must use https://"));
    };

    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let authority = &rest[..authority_end];
    if authority.is_empty() {
        return Err(bad_url("JWKS URL missing host"));
    }
    if authority.contains('\\') {
        return Err(bad_url("JWKS URL authority must not contain backslashes"));
    }
    if authority.contains('@') {
        return Err(bad_url("JWKS URL must not contain embedded credentials"));
    }

    let host = parse_authority_host(authority)?;
    if is_http {
        if !allow_loopback_http {
            return Err(bad_url("JWKS URL must use https://"));
        }
        let is_loopback =
            host.eq_ignore_ascii_case("localhost") || host == "127.0.0.1" || host == "[::1]";
        if !is_loopback {
            return Err(bad_url(
                "plain http:// JWKS URL is only permitted for loopback hosts",
            ));
        }
    }

    Ok(())
}

fn parse_authority_host(authority: &str) -> Result<&str, LiteError> {
    if authority.starts_with('[') {
        let Some(close) = authority.find(']') else {
            return Err(bad_url("JWKS URL contains unclosed IPv6 host bracket"));
        };
        if close <= 1 {
            return Err(bad_url("JWKS URL contains empty IPv6 host"));
        }
        let host = &authority[..=close];
        let tail = &authority[close + 1..];
        if !tail.is_empty() {
            let Some(port) = tail.strip_prefix(':') else {
                return Err(bad_url("JWKS URL contains invalid host suffix"));
            };
            validate_port(port)?;
        }
        return Ok(host);
    }

    match authority.split_once(':') {
        Some((host, port)) => {
            if host.is_empty() || port.contains(':') {
                return Err(bad_url("JWKS URL contains invalid host"));
            }
            validate_port(port)?;
            Ok(host)
        }
        None => Ok(authority),
    }
}

fn validate_port(port: &str) -> Result<(), LiteError> {
    if !port.bytes().all(|b| b.is_ascii_digit()) {
        return Err(bad_url("JWKS URL port must be numeric"));
    }
    match port.parse::<u16>() {
        Ok(1..) => Ok(()),
        _ => Err(bad_url("JWKS URL port must be between 1 and 65535")),
    }
}

pub(crate) fn fetch_jwks_payload<F: JwksFetcher>(
    jwks_url: &str,
    fetcher: &F,
) -> Result<String, LiteError> {
    validate_jwks_url(jwks_url, false)?;
    fetcher.fetch_jwks_json(jwks_url)
}

pub(crate) fn is_unknown_kid_error(err: &LiteError) -> bool {
    matches!(
        err,
        LiteError::AuthorizationDenied { resource }
            if resource.starts_with("JWT kid '") && resource.ends_with("' not found in JWKS")
    )
}

fn bad_url(detail: &str) -> LiteError {
    LiteError::BadRequest {
        detail: detail.into(),
    }
}
