//! Sync client configuration types.

use std::sync::Arc;
use std::time::Duration;

/// Token provider callback type.
///
/// Called when the sync client needs a fresh JWT token — either proactively
/// before expiry or reactively after an auth rejection. The provider should
/// return a fresh JWT token string.
///
/// # Example
/// ```ignore
/// let provider: TokenProvider = Arc::new(|| Box::pin(async {
///     my_auth_service.get_token().await
/// }));
/// ```
pub type TokenProvider = Arc<
    dyn Fn() -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + Send>>
        + Send
        + Sync,
>;

/// Sync client configuration.
#[derive(Clone)]
pub struct SyncConfig {
    /// WebSocket URL to the Origin sync endpoint (e.g., `wss://api.nodedb.cloud/sync`).
    pub url: String,
    /// JWT bearer token for initial authentication.
    pub jwt_token: String,
    /// Client version string (sent in handshake).
    pub client_version: String,
    /// Minimum backoff on reconnect.
    pub min_backoff: Duration,
    /// Maximum backoff on reconnect.
    pub max_backoff: Duration,
    /// Keepalive ping interval.
    pub ping_interval: Duration,
    /// Maximum deltas to batch in a single push.
    pub max_batch_size: usize,
    /// Token provider for automatic refresh. If `None`, no auto-refresh occurs.
    pub token_provider: Option<TokenProvider>,
    /// Token lifetime in seconds (used to schedule proactive refresh at 80%).
    /// If 0, no proactive refresh occurs — only reactive on auth rejection.
    pub token_lifetime_secs: u64,
    /// Tenant the session authenticates as. Synthesized collection
    /// descriptors carry this tenant. Defaults to 1.
    pub tenant_id: u64,
    /// Allow connecting with an empty JWT and no `token_provider`
    /// (unauthenticated trust mode). Defaults to `false` (fail-closed).
    pub allow_unauthenticated_trust_mode: bool,
}

impl std::fmt::Debug for SyncConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SyncConfig")
            .field("url", &self.url)
            .field("jwt_token", &"[REDACTED]")
            .field("client_version", &self.client_version)
            .field("min_backoff", &self.min_backoff)
            .field("max_backoff", &self.max_backoff)
            .field("ping_interval", &self.ping_interval)
            .field("max_batch_size", &self.max_batch_size)
            .field("token_provider", &self.token_provider.is_some())
            .field("token_lifetime_secs", &self.token_lifetime_secs)
            .field("tenant_id", &self.tenant_id)
            .field(
                "allow_unauthenticated_trust_mode",
                &self.allow_unauthenticated_trust_mode,
            )
            .finish()
    }
}

impl SyncConfig {
    pub fn new(url: impl Into<String>, jwt_token: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            jwt_token: jwt_token.into(),
            client_version: env!("CARGO_PKG_VERSION").to_string(),
            min_backoff: Duration::from_secs(1),
            max_backoff: Duration::from_secs(60),
            ping_interval: Duration::from_secs(30),
            max_batch_size: 100,
            token_provider: None,
            token_lifetime_secs: 0,
            tenant_id: 1,
            allow_unauthenticated_trust_mode: false,
        }
    }

    /// Set a token provider for automatic JWT refresh.
    pub fn with_token_provider(mut self, provider: TokenProvider, lifetime_secs: u64) -> Self {
        self.token_provider = Some(provider);
        self.token_lifetime_secs = lifetime_secs;
        self
    }

    /// Set the tenant the session authenticates as.
    pub fn with_tenant_id(mut self, tenant_id: u64) -> Self {
        self.tenant_id = tenant_id;
        self
    }

    /// Allow or forbid unauthenticated trust mode (empty JWT with no token provider).
    pub fn with_trust_mode(mut self, allow: bool) -> Self {
        self.allow_unauthenticated_trust_mode = allow;
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_tenant_id_is_one() {
        let config = SyncConfig::new("wss://localhost:9090/sync", "t");
        assert_eq!(config.tenant_id, 1);
    }

    #[test]
    fn with_tenant_id_sets_tenant() {
        let config = SyncConfig::new("wss://localhost:9090/sync", "t").with_tenant_id(42);
        assert_eq!(config.tenant_id, 42);
    }

    #[test]
    fn trust_mode_defaults_false_and_builder_sets_it() {
        let config = SyncConfig::new("wss://localhost:9090/sync", "");
        assert!(!config.allow_unauthenticated_trust_mode);
        let config = config.with_trust_mode(true);
        assert!(config.allow_unauthenticated_trust_mode);
    }
}

/// Connection state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncState {
    /// Not connected, not trying.
    Disconnected,
    /// Attempting to connect.
    Connecting,
    /// Connected and authenticated.
    Connected,
    /// Connection lost, backing off before retry.
    Reconnecting,
}
