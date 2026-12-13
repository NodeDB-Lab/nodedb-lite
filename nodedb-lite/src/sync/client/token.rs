//! JWT token refresh (proactive at 80% lifetime, reactive on auth failure).
//!
//! On a successful refresh both `token_refresh_pending` and
//! `push_paused_for_auth` are cleared.  On failure `push_paused_for_auth`
//! remains set (push stays paused) and an exponential backoff interval is
//! applied before the next refresh attempt is permitted.  The provider call
//! itself is wrapped in a 30-second timeout so a hung provider cannot block
//! the sync task indefinitely.

use std::sync::atomic::Ordering;

use nodedb_types::sync::wire::{TokenRefreshAckMsg, TokenRefreshMsg, TokenRefreshRequiredMsg};

use super::state::SyncClient;

/// Minimum interval (ms) between consecutive token refresh attempts after failure.
pub const TOKEN_REFRESH_MIN_BACKOFF_MS: u64 = 5_000; // 5 s

/// Maximum backoff interval (ms) between refresh attempts.
const TOKEN_REFRESH_MAX_BACKOFF_MS: u64 = 300_000; // 5 min

/// Timeout for a single provider() call.
const TOKEN_PROVIDER_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

impl SyncClient {
    /// Current JWT token used for handshakes.
    pub async fn current_token(&self) -> String {
        self.current_token.lock().await.clone()
    }

    /// Stage a new JWT token manually.
    ///
    /// When connected, the push loop transmits a `TokenRefresh` frame and
    /// commits the token upon `TokenRefreshAck`. When disconnected, the next
    /// connect adopts it before building the handshake.
    pub async fn update_token(&self, new_token: impl Into<String>) {
        *self.pending_manual_token.lock().await = Some(new_token.into());
    }

    /// Whether a manual token update is staged.
    pub(crate) async fn has_pending_manual_token(&self) -> bool {
        self.pending_manual_token.lock().await.is_some()
    }

    /// Whether a `TokenRefresh` request is awaiting `TokenRefreshAck`.
    pub(crate) async fn is_token_refresh_pending(&self) -> bool {
        *self.token_refresh_pending.lock().await
    }

    /// Take a manually staged token update for sending as a `TokenRefresh`
    /// frame over the active session.
    pub(crate) async fn take_manual_token_refresh(&self) -> Option<TokenRefreshMsg> {
        let new_token = {
            let mut pending = self.token_refresh_pending.lock().await;
            if *pending {
                return None;
            }
            let mut pending_refresh = self.pending_refresh_token.lock().await;
            let new_token = self.pending_manual_token.lock().await.take()?;
            if new_token.is_empty() && !self.config.allow_unauthenticated_trust_mode {
                tracing::warn!("ignoring empty manual token update when trust mode is disabled");
                return None;
            }
            *pending_refresh = Some(new_token.clone());
            *pending = true;
            new_token
        };
        *self.token_last_attempt_ms.lock().await = crate::runtime::now_millis();
        Some(TokenRefreshMsg { new_token })
    }

    /// Re-stage an unsent manual token after a transport send failure.
    pub(crate) async fn requeue_manual_token(&self, token: String) {
        let mut pending = self.token_refresh_pending.lock().await;
        *pending = false;
        *self.pending_refresh_token.lock().await = None;
        let mut slot = self.pending_manual_token.lock().await;
        if slot.is_none() {
            *slot = Some(token);
        }
    }

    /// Restore a `TokenRefreshRequired` hint after a transport send failure.
    pub(crate) async fn requeue_requested_token_refresh(&self) {
        let mut pending = self.token_refresh_pending.lock().await;
        *pending = false;
        *self.pending_refresh_token.lock().await = None;
        self.token_refresh_requested.store(true, Ordering::Release);
    }

    /// Refresh or adopt a queued token before opening a WebSocket connection.
    pub(crate) async fn refresh_token_before_connect(&self) {
        // Any in-flight refresh from a dropped socket is dead.
        *self.token_refresh_pending.lock().await = false;
        *self.pending_refresh_token.lock().await = None;

        if let Some(manual_token) = self.pending_manual_token.lock().await.take() {
            self.commit_new_token(manual_token).await;
            return;
        }

        let needs_refresh = self.handshake_auth_rejected.load(Ordering::Acquire)
            || *self.push_paused_for_auth.lock().await
            || self.token_refresh_requested.load(Ordering::Acquire)
            || self.current_token().await.is_empty()
            || self.should_refresh_token().await;

        if !needs_refresh || self.config.token_provider.is_none() {
            return;
        }

        if let Some(msg) = self.initiate_token_refresh().await {
            self.commit_new_token(msg.new_token).await;
        }
    }

    /// Check if the JWT token needs proactive refresh (at 80% of lifetime).
    ///
    /// Returns `true` if a refresh should be initiated. Called from the
    /// ping loop to piggyback on the keepalive timer.
    pub async fn should_refresh_token(&self) -> bool {
        if self.config.token_provider.is_none() || self.config.token_lifetime_secs == 0 {
            return false;
        }
        if *self.token_refresh_pending.lock().await {
            return false;
        }
        let set_at = *self.token_set_at_ms.lock().await;
        let now = crate::runtime::now_millis();
        let elapsed_ms = now.saturating_sub(set_at);
        let threshold_ms = self.config.token_lifetime_secs * 800; // 80% of lifetime
        elapsed_ms >= threshold_ms
    }

    /// Check if a token refresh attempt is currently allowed given the backoff.
    ///
    /// Returns `false` if the minimum retry interval since the last attempt has
    /// not elapsed yet. Called by `push_control_messages` before invoking
    /// `initiate_token_refresh`.
    pub async fn is_refresh_backoff_elapsed(&self) -> bool {
        let last = *self.token_last_attempt_ms.lock().await;
        if last == 0 {
            return true;
        }
        let backoff = *self.token_refresh_backoff_ms.lock().await;
        let now = crate::runtime::now_millis();
        now.saturating_sub(last) >= backoff
    }

    /// Initiate a token refresh via the token provider.
    ///
    /// Marks a refresh as in-flight, calls the provider with a 30-second
    /// timeout, and returns the new token message on success.  On failure
    /// (provider returns `None` or times out) the `token_refresh_pending` flag
    /// is cleared, `push_paused_for_auth` is kept `true` (push remains paused),
    /// and the backoff doubles for the next attempt.
    pub async fn initiate_token_refresh(&self) -> Option<TokenRefreshMsg> {
        let provider = self.config.token_provider.as_ref()?;

        {
            let mut pending = self.token_refresh_pending.lock().await;
            if *pending {
                return None;
            }
            *pending = true;
        }

        // Record that we are starting an attempt now.
        *self.token_last_attempt_ms.lock().await = crate::runtime::now_millis();

        tracing::info!("initiating JWT token refresh");

        let fut = provider();
        let result = tokio::time::timeout(TOKEN_PROVIDER_TIMEOUT, fut).await;

        match result {
            Ok(Some(new_token)) => {
                if new_token.is_empty() && !self.config.allow_unauthenticated_trust_mode {
                    tracing::warn!("token provider returned empty token; keeping push paused");
                    self.on_refresh_failure().await;
                    return None;
                }
                // Stage until TokenRefreshAck (or pre-connect commit); reset backoff.
                *self.pending_refresh_token.lock().await = Some(new_token.clone());
                *self.token_refresh_backoff_ms.lock().await = TOKEN_REFRESH_MIN_BACKOFF_MS;
                Some(TokenRefreshMsg { new_token })
            }
            Ok(None) => {
                // Provider signalled failure (returned None).
                tracing::warn!("token provider returned None; keeping push paused");
                self.on_refresh_failure().await;
                None
            }
            Err(_elapsed) => {
                // Provider call timed out.
                tracing::warn!(
                    timeout_secs = TOKEN_PROVIDER_TIMEOUT.as_secs(),
                    "token provider timed out; keeping push paused"
                );
                self.on_refresh_failure().await;
                None
            }
        }
    }

    /// Handle a TokenRefreshAck from Origin.
    pub async fn handle_token_refresh_ack(&self, ack: &TokenRefreshAckMsg) {
        let staged = {
            let mut pending = self.token_refresh_pending.lock().await;
            *pending = false;
            self.pending_refresh_token.lock().await.take()
        };

        if ack.success {
            if let Some(tok) = staged {
                *self.current_token.lock().await = tok;
            }
            *self.token_set_at_ms.lock().await = crate::runtime::now_millis();
            *self.push_paused_for_auth.lock().await = false;
            *self.token_refresh_backoff_ms.lock().await = TOKEN_REFRESH_MIN_BACKOFF_MS;
            self.faults.lock().await.clear_token();
            tracing::info!(
                expires_in_secs = ack.expires_in_secs,
                "JWT token refresh accepted by Origin"
            );
        } else {
            // Origin rejected the new token — stay paused and back off.
            tracing::warn!(
                error = ack.error.as_deref().unwrap_or("unknown"),
                "JWT token refresh rejected by Origin; keeping push paused"
            );
            self.apply_backoff().await;
        }
    }

    /// Handle a `TokenRefreshAck` whose body did not decode.
    ///
    /// The refresh counts as failed. Push stays paused, and a later tick
    /// retries the refresh after the backoff.
    pub(crate) async fn handle_undecodable_token_refresh_ack(&self) {
        self.on_refresh_failure().await;
    }

    /// Handle a `TokenRefreshRequired` hint: the session's token entered
    /// Origin's refresh window.
    ///
    /// With a token provider, the next push tick fetches a fresh token and
    /// sends `TokenRefresh`. Without one, the hint is recorded as a
    /// [`SyncFault::TokenRefreshUnavailable`](super::SyncFault::TokenRefreshUnavailable).
    /// Origin sends one hint per token, so the request stays set until a
    /// refresh goes out.
    pub async fn handle_token_refresh_required(&self, msg: &TokenRefreshRequiredMsg) {
        if self.config.token_provider.is_none() {
            tracing::error!(
                expires_in_secs = msg.expires_in_secs,
                "Origin asks for a token refresh, and the sync config has no token provider"
            );
            self.faults.lock().await.set_token(msg.expires_in_secs);
            return;
        }
        tracing::info!(
            expires_in_secs = msg.expires_in_secs,
            "Origin asks for a token refresh"
        );
        self.token_refresh_requested.store(true, Ordering::Release);
    }

    /// The `TokenRefresh` a hint asked for, when one is due.
    ///
    /// Returns `None` with no hint pending, while the refresh backoff runs,
    /// or when the provider fails. A failed attempt keeps the request, so a
    /// later tick retries it. A refresh already in flight serves the hint.
    pub(crate) async fn take_requested_token_refresh(&self) -> Option<TokenRefreshMsg> {
        if !self.token_refresh_requested.load(Ordering::Acquire) {
            return None;
        }
        if *self.token_refresh_pending.lock().await {
            self.token_refresh_requested.store(false, Ordering::Release);
            return None;
        }
        if !self.is_refresh_backoff_elapsed().await {
            return None;
        }
        let msg = self.initiate_token_refresh().await?;
        self.token_refresh_requested.store(false, Ordering::Release);
        Some(msg)
    }

    /// Pause delta push due to auth failure. Called when Origin rejects
    /// with PermissionDenied, indicating the token has expired.
    pub async fn pause_for_auth(&self) {
        *self.push_paused_for_auth.lock().await = true;
        tracing::warn!("delta push paused — auth failure, awaiting token refresh");
    }

    /// Check if push is paused for auth.
    pub async fn is_push_paused_for_auth(&self) -> bool {
        *self.push_paused_for_auth.lock().await
    }

    // ── Internal helpers ──────────────────────────────────────────────────────

    /// Called when a token refresh attempt fails (provider error or timeout).
    ///
    /// Clears `token_refresh_pending` so the next ping-loop tick can retry,
    /// but keeps `push_paused_for_auth = true` so no deltas are sent.
    /// Doubles the backoff for the next attempt.
    async fn commit_new_token(&self, token: String) {
        *self.token_refresh_pending.lock().await = false;
        *self.pending_refresh_token.lock().await = None;
        *self.current_token.lock().await = token;
        *self.token_set_at_ms.lock().await = crate::runtime::now_millis();
        *self.push_paused_for_auth.lock().await = false;
        self.handshake_auth_rejected.store(false, Ordering::Release);
        self.token_refresh_requested.store(false, Ordering::Release);
        *self.token_refresh_backoff_ms.lock().await = TOKEN_REFRESH_MIN_BACKOFF_MS;
        self.faults.lock().await.clear_token();
    }

    async fn on_refresh_failure(&self) {
        *self.token_refresh_pending.lock().await = false;
        *self.pending_refresh_token.lock().await = None;
        // push_paused_for_auth stays true — push remains paused until a
        // successful refresh+ack cycle clears it in handle_token_refresh_ack.
        self.apply_backoff().await;
    }

    /// Double the backoff, capped at `TOKEN_REFRESH_MAX_BACKOFF_MS`.
    async fn apply_backoff(&self) {
        let mut backoff = self.token_refresh_backoff_ms.lock().await;
        *backoff = (*backoff * 2).min(TOKEN_REFRESH_MAX_BACKOFF_MS);
        tracing::debug!(
            next_backoff_ms = *backoff,
            "token refresh backoff increased"
        );
    }
}

#[cfg(test)]
#[path = "token_tests.rs"]
mod tests;
