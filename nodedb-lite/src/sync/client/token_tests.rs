use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use nodedb_types::sync::wire::{HandshakeAckMsg, SYNC_WIRE_VERSION};

use super::*;
use crate::sync::client::SyncConfig;

fn make_config_with_provider(returns: Option<&'static str>) -> SyncConfig {
    let provider: crate::sync::client::config::TokenProvider =
        Arc::new(move || Box::pin(async move { returns.map(|s| s.to_string()) }));
    SyncConfig::new("wss://localhost:9090/sync", "test.jwt.token")
        .with_token_provider(provider, 3600)
}

#[tokio::test]
async fn refresh_failure_keeps_push_paused() {
    let config = make_config_with_provider(None);
    let client = SyncClient::new(config);
    client.pause_for_auth().await;

    let result = client.initiate_token_refresh().await;
    assert!(result.is_none());

    assert!(client.is_push_paused_for_auth().await);
    assert!(!*client.token_refresh_pending.lock().await);
}

#[tokio::test]
async fn refresh_failure_applies_backoff() {
    let config = make_config_with_provider(None);
    let client = SyncClient::new(config);
    client.pause_for_auth().await;

    let initial_backoff = *client.token_refresh_backoff_ms.lock().await;

    client.initiate_token_refresh().await;
    let after_first = *client.token_refresh_backoff_ms.lock().await;
    assert_eq!(
        after_first,
        (initial_backoff * 2).min(TOKEN_REFRESH_MAX_BACKOFF_MS)
    );

    client.initiate_token_refresh().await;
    let after_second = *client.token_refresh_backoff_ms.lock().await;
    assert_eq!(
        after_second,
        (after_first * 2).min(TOKEN_REFRESH_MAX_BACKOFF_MS)
    );
}

#[tokio::test]
async fn refresh_success_clears_pause_and_resets_backoff() {
    let config = make_config_with_provider(Some("fresh-jwt-token"));
    let client = SyncClient::new(config);
    client.pause_for_auth().await;

    *client.token_refresh_backoff_ms.lock().await = 60_000;

    let msg = client.initiate_token_refresh().await;
    assert!(msg.is_some());
    assert_eq!(msg.unwrap().new_token, "fresh-jwt-token");
    assert_eq!(
        client.current_token().await,
        "test.jwt.token",
        "staged token commits only after TokenRefreshAck"
    );

    client
        .handle_token_refresh_ack(&TokenRefreshAckMsg {
            success: true,
            expires_in_secs: 3600,
            error: None,
        })
        .await;

    assert!(!client.is_push_paused_for_auth().await);
    assert_eq!(client.current_token().await, "fresh-jwt-token");
    assert_eq!(
        *client.token_refresh_backoff_ms.lock().await,
        TOKEN_REFRESH_MIN_BACKOFF_MS
    );
}

#[tokio::test]
async fn current_token_persists_across_ack_and_updates_handshake() {
    let client = SyncClient::new(make_config_with_provider(Some("rotated-jwt")));
    client.pause_for_auth().await;
    client.faults.lock().await.set_token(10);
    *client.token_set_at_ms.lock().await = 1;

    let msg = client.initiate_token_refresh().await.expect("refresh msg");
    assert_eq!(msg.new_token, "rotated-jwt");
    assert_eq!(client.current_token().await, "test.jwt.token");

    // Failed ack does not commit staged token.
    client
        .handle_token_refresh_ack(&TokenRefreshAckMsg {
            success: false,
            expires_in_secs: 0,
            error: Some("rejected".into()),
        })
        .await;
    assert_eq!(client.current_token().await, "test.jwt.token");
    assert!(client.is_push_paused_for_auth().await);

    // Re-stage and accept: commits current_token, clears pause/faults/backoff, updates timestamp.
    client.initiate_token_refresh().await.expect("refresh msg");
    client
        .handle_token_refresh_ack(&TokenRefreshAckMsg {
            success: true,
            expires_in_secs: 3600,
            error: None,
        })
        .await;
    assert_eq!(client.current_token().await, "rotated-jwt");
    assert!(!client.is_push_paused_for_auth().await);
    assert!(!client.is_token_refresh_pending().await);
    assert!(client.sync_faults().await.is_empty());
    assert!(*client.token_set_at_ms.lock().await > 1);

    let identity = crate::identity::LiteIdentity {
        lite_id: "lite-1".into(),
        epoch: 1,
        peer_id: 7,
    };
    let hs = client.build_handshake(&identity).await;
    assert_eq!(hs.jwt_token, "rotated-jwt");
}

#[tokio::test]
async fn update_token_commits_via_manual_refresh_ack_and_reconnect() {
    let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "initial-jwt"));
    client.pause_for_auth().await;
    client.update_token("manual-jwt-1").await;

    let msg = client
        .take_manual_token_refresh()
        .await
        .expect("manual refresh");
    assert_eq!(msg.new_token, "manual-jwt-1");
    assert!(client.take_manual_token_refresh().await.is_none());

    client
        .handle_token_refresh_ack(&TokenRefreshAckMsg {
            success: true,
            expires_in_secs: 3600,
            error: None,
        })
        .await;
    assert_eq!(client.current_token().await, "manual-jwt-1");
    assert!(!client.is_push_paused_for_auth().await);

    // Disconnected path: update_token before connect promotes directly in refresh_token_before_connect.
    client.update_token("manual-jwt-2").await;
    client.refresh_token_before_connect().await;
    assert_eq!(client.current_token().await, "manual-jwt-2");
    assert!(!client.has_pending_manual_token().await);
}

#[tokio::test]
async fn pre_reconnect_refresh_runs_after_handshake_auth_rejection() {
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let provider: crate::sync::client::config::TokenProvider = Arc::new(move || {
        let n = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { Some(format!("fresh-{n}")) })
    });
    let client = SyncClient::new(
        SyncConfig::new("wss://localhost:9090/sync", "expired-jwt")
            .with_token_provider(provider, 0),
    );

    // Fork failure does not set handshake_auth_rejected.
    let fork_ack = HandshakeAckMsg {
        success: false,
        session_id: String::new(),
        server_clock: Default::default(),
        error: Some("fork".into()),
        fork_detected: true,
        server_wire_version: SYNC_WIRE_VERSION,
        producer_id: 0,
        accepted_epoch: 0,
        delta_signing_key: [0; 32],
        server_watermark: 0,
    };
    assert!(!client.handle_handshake_ack(&fork_ack).await);
    assert!(!client.handshake_auth_rejected.load(Ordering::Acquire));

    client.refresh_token_before_connect().await;
    assert_eq!(calls.load(Ordering::SeqCst), 0);

    // Non-fork / non-version handshake failure sets handshake_auth_rejected.
    let auth_ack = HandshakeAckMsg {
        fork_detected: false,
        error: Some("invalid jwt".into()),
        ..fork_ack
    };
    assert!(!client.handle_handshake_ack(&auth_ack).await);
    assert!(client.handshake_auth_rejected.load(Ordering::Acquire));

    client.refresh_token_before_connect().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(client.current_token().await, "fresh-1");
    assert!(!client.handshake_auth_rejected.load(Ordering::Acquire));
}

#[tokio::test]
async fn backoff_enforced_between_attempts() {
    let config = make_config_with_provider(None);
    let client = SyncClient::new(config);

    *client.token_last_attempt_ms.lock().await = crate::runtime::now_millis();
    *client.token_refresh_backoff_ms.lock().await = TOKEN_REFRESH_MIN_BACKOFF_MS;

    assert!(!client.is_refresh_backoff_elapsed().await);

    *client.token_last_attempt_ms.lock().await = 0;
    assert!(client.is_refresh_backoff_elapsed().await);
}

#[tokio::test]
async fn a_refresh_hint_with_a_provider_refreshes_once() {
    let client = SyncClient::new(make_config_with_provider(Some("hinted-jwt")));
    assert!(client.take_requested_token_refresh().await.is_none());

    client
        .handle_token_refresh_required(&TokenRefreshRequiredMsg {
            expires_in_secs: 30,
        })
        .await;
    let msg = client.take_requested_token_refresh().await;
    assert_eq!(msg.map(|m| m.new_token).as_deref(), Some("hinted-jwt"));
    assert!(client.take_requested_token_refresh().await.is_none());
    assert!(client.sync_faults().await.is_empty());
}

#[tokio::test]
async fn a_refresh_hint_survives_a_failed_provider() {
    let client = SyncClient::new(make_config_with_provider(None));
    client
        .handle_token_refresh_required(&TokenRefreshRequiredMsg {
            expires_in_secs: 30,
        })
        .await;
    assert!(client.take_requested_token_refresh().await.is_none());
    assert!(client.token_refresh_requested.load(Ordering::Acquire));
}

#[tokio::test]
async fn a_refresh_hint_without_a_provider_is_a_fault() {
    let client = SyncClient::new(SyncConfig::new("wss://localhost:9090/sync", "t"));
    client
        .handle_token_refresh_required(&TokenRefreshRequiredMsg {
            expires_in_secs: 12,
        })
        .await;
    assert!(client.take_requested_token_refresh().await.is_none());
    assert_eq!(
        client.sync_faults().await,
        vec![crate::sync::client::SyncFault::TokenRefreshUnavailable {
            expires_in_secs: 12
        }]
    );
}

#[tokio::test]
async fn backoff_capped_at_max() {
    let config = make_config_with_provider(None);
    let client = SyncClient::new(config);

    *client.token_refresh_backoff_ms.lock().await = TOKEN_REFRESH_MAX_BACKOFF_MS / 2 + 1;
    client.apply_backoff().await;
    assert_eq!(
        *client.token_refresh_backoff_ms.lock().await,
        TOKEN_REFRESH_MAX_BACKOFF_MS
    );

    client.apply_backoff().await;
    assert_eq!(
        *client.token_refresh_backoff_ms.lock().await,
        TOKEN_REFRESH_MAX_BACKOFF_MS
    );
}
