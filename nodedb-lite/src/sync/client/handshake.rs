//! Handshake: build outgoing `HandshakeMsg`, process incoming `HandshakeAckMsg`.

use std::sync::atomic::Ordering;

use nodedb_types::sync::wire::{
    HandshakeAckMsg, HandshakeMsg, SYNC_WIRE_VERSION, SyncWireVersionMismatch,
};

use super::config::SyncState;
use super::state::SyncClient;

impl SyncClient {
    /// Build a handshake message from current state and the instance identity.
    ///
    /// The identity is a parameter rather than client state because it changes
    /// while the client is alive: a reported fork replaces it wholesale, and a
    /// peer-id collision rotates part of it. A handshake built from a cached
    /// copy would re-present the identity Origin just rejected.
    pub async fn build_handshake(&self, identity: &crate::identity::LiteIdentity) -> HandshakeMsg {
        let last_server_watermark = self.server_watermark().await;
        // Each held collection is a vector clock key, so Origin replays the
        // purges of it this replica missed. A replica with no watermark never
        // finished a handshake, so it holds no Origin state and names none:
        // its local-only collections are not Origin's to purge.
        let held = if last_server_watermark == 0 {
            std::collections::BTreeSet::new()
        } else {
            self.held_collections().await
        };
        let clock = self.clock.lock().await;
        let shapes = self.shapes.lock().await;

        let wire_clock = clock.to_wire();
        let mut vector_clock: std::collections::HashMap<_, _> = held
            .into_iter()
            .map(|collection| (collection, std::collections::HashMap::new()))
            .collect();
        // The peer clock travels under `_global`: `{ peer_hex: counter }`.
        vector_clock.insert("_global".to_string(), wire_clock);

        let jwt_token = self.current_token().await;
        HandshakeMsg {
            jwt_token,
            vector_clock,
            subscribed_shapes: shapes.active_shape_ids(),
            client_version: self.config.client_version.clone(),
            lite_id: identity.lite_id.clone(),
            epoch: identity.epoch,
            wire_version: SYNC_WIRE_VERSION,
            last_server_watermark,
        }
    }

    /// Process a handshake acknowledgment from Origin.
    ///
    /// An ack at another sync wire version is refused whatever its `success`
    /// flag says: frames of the other layout do not decode. The mismatch is
    /// recorded as a [`SyncFault::WireVersion`](super::SyncFault::WireVersion).
    pub async fn handle_handshake_ack(&self, ack: &HandshakeAckMsg) -> bool {
        if let Some(mismatch) = wire_version_mismatch(ack) {
            tracing::error!(
                client = mismatch.client,
                server = mismatch.server,
                "Origin speaks another sync wire version; sync stops"
            );
            self.faults.lock().await.set_wire(mismatch);
            return false;
        }
        if !ack.success {
            if !ack.fork_detected {
                self.handshake_auth_rejected.store(true, Ordering::Release);
            }
            tracing::warn!(
                error = ack.error.as_deref().unwrap_or("unknown"),
                "handshake rejected by Origin"
            );
            return false;
        }

        self.handshake_auth_rejected.store(false, Ordering::Release);
        *self.push_paused_for_auth.lock().await = false;
        {
            let mut pending = self.token_refresh_pending.lock().await;
            *pending = false;
            *self.pending_refresh_token.lock().await = None;
        }
        *self.session_id.lock().await = Some(ack.session_id.clone());
        // New session — every collection must be re-announced before its
        // first delta so Origin materializes it and answers its incarnation,
        // even if it was already announced in a prior session.
        self.announces.lock().await.reset();
        self.faults.lock().await.clear_session();

        let mut clock = self.clock.lock().await;
        for (peer_hex, &counter) in &ack.server_clock {
            if let Ok(peer_id) = u64::from_str_radix(peer_hex, 16) {
                clock.advance(peer_id, counter);
            }
        }
        drop(clock);

        self.set_producer_id(ack.producer_id).await;
        self.set_accepted_epoch(ack.accepted_epoch).await;

        *self.state.lock().await = SyncState::Connected;
        tracing::info!(
            session = %ack.session_id,
            producer_id = ack.producer_id,
            accepted_epoch = ack.accepted_epoch,
            "sync handshake accepted"
        );
        true
    }

    /// The session ID of the last handshake Origin accepted. `None` before
    /// the first one.
    pub(crate) async fn session_id(&self) -> Option<String> {
        self.session_id.lock().await.clone()
    }

    /// The wire version mismatch of the last refused handshake, if any.
    pub(crate) async fn wire_version_fault(&self) -> Option<SyncWireVersionMismatch> {
        self.faults.lock().await.wire()
    }
}

/// The mismatch an ack shows: a refusal at another version, or an accept
/// at another version.
fn wire_version_mismatch(ack: &HandshakeAckMsg) -> Option<SyncWireVersionMismatch> {
    ack.wire_version_mismatch().or_else(|| {
        (ack.server_wire_version != SYNC_WIRE_VERSION).then_some(SyncWireVersionMismatch {
            client: SYNC_WIRE_VERSION,
            server: ack.server_wire_version,
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::client::SyncConfig;

    fn make_config() -> SyncConfig {
        SyncConfig::new("wss://localhost:9090/sync", "test.jwt.token")
    }

    #[tokio::test]
    async fn build_handshake() {
        let client = SyncClient::new(make_config());

        {
            let mut shapes = client.shapes().lock().await;
            shapes.subscribe(nodedb_types::sync::shape::ShapeDefinition {
                shape_id: "s1".into(),
                tenant_id: 1,
                shape_type: nodedb_types::sync::shape::ShapeType::Document {
                    collection: "orders".into(),
                    predicate: Vec::new(),
                },
                description: "test".into(),
                field_filter: vec![],
            });
        }

        let identity = crate::identity::LiteIdentity {
            lite_id: "lite-1".into(),
            epoch: 3,
            peer_id: 42,
        };
        let hs = client.build_handshake(&identity).await;
        assert_eq!(hs.jwt_token, "test.jwt.token");
        assert_eq!(hs.subscribed_shapes, vec!["s1"]);
    }

    /// The handshake names the stored watermark and, once there is one,
    /// every held collection as a vector clock key.
    #[tokio::test]
    async fn a_handshake_carries_the_watermark_and_the_held_collections() {
        let client = SyncClient::new(make_config());
        client
            .adopt_incarnation("orders", nodedb_types::hlc::Hlc::new(5, 0))
            .await;
        let identity = crate::identity::LiteIdentity {
            lite_id: "lite-1".into(),
            epoch: 1,
            peer_id: 7,
        };

        let fresh = client.build_handshake(&identity).await;
        assert_eq!(fresh.last_server_watermark, 0);
        assert!(
            !fresh.vector_clock.contains_key("orders"),
            "a replica with no watermark names no held collection"
        );

        client.set_server_watermark(77).await;
        let resumed = client.build_handshake(&identity).await;
        assert_eq!(resumed.last_server_watermark, 77);
        assert!(resumed.vector_clock.contains_key("orders"));
        assert!(resumed.vector_clock.contains_key("_global"));
    }

    #[tokio::test]
    async fn handle_handshake_ack_success() {
        let client = SyncClient::new(make_config());
        let ack = HandshakeAckMsg {
            success: true,
            session_id: "sess-123".into(),
            server_clock: std::collections::HashMap::new(),
            error: None,
            fork_detected: false,
            server_wire_version: 1,
            producer_id: 0,
            accepted_epoch: 0,
            // All zeros = signing unavailable for this session.
            delta_signing_key: [0u8; 32],
            server_watermark: 0,
        };

        assert!(client.handle_handshake_ack(&ack).await);
        assert_eq!(client.state().await, SyncState::Connected);
    }

    #[tokio::test]
    async fn handle_handshake_ack_failure() {
        let client = SyncClient::new(make_config());
        let ack = HandshakeAckMsg {
            success: false,
            session_id: String::new(),
            server_clock: std::collections::HashMap::new(),
            error: Some("invalid token".into()),
            fork_detected: false,
            server_wire_version: 1,
            producer_id: 0,
            accepted_epoch: 0,
            // All zeros = signing unavailable for this session.
            delta_signing_key: [0u8; 32],
            server_watermark: 0,
        };

        assert!(!client.handle_handshake_ack(&ack).await);
        assert_eq!(client.state().await, SyncState::Disconnected);
    }

    #[tokio::test]
    async fn a_handshake_states_the_sync_wire_version() {
        let client = SyncClient::new(make_config());
        let identity = crate::identity::LiteIdentity {
            lite_id: "lite-1".into(),
            epoch: 1,
            peer_id: 7,
        };
        let hs = client.build_handshake(&identity).await;
        assert_eq!(hs.wire_version, SYNC_WIRE_VERSION);
        assert_eq!(hs.check_wire_version(), Ok(()));
    }

    /// An ack at another sync wire version is refused, accepted or not, and
    /// the mismatch is a fault the application can read.
    #[tokio::test]
    async fn an_ack_at_another_wire_version_is_a_fault() {
        for success in [true, false] {
            let client = SyncClient::new(make_config());
            let ack = HandshakeAckMsg {
                success,
                session_id: "sess".into(),
                server_clock: std::collections::HashMap::new(),
                error: None,
                fork_detected: false,
                server_wire_version: SYNC_WIRE_VERSION + 1,
                producer_id: 0,
                accepted_epoch: 0,
                delta_signing_key: [0u8; 32],
                server_watermark: 0,
            };
            assert!(!client.handle_handshake_ack(&ack).await);
            let mismatch = SyncWireVersionMismatch {
                client: SYNC_WIRE_VERSION,
                server: SYNC_WIRE_VERSION + 1,
            };
            assert_eq!(client.wire_version_fault().await, Some(mismatch));
            assert_eq!(
                client.sync_faults().await,
                vec![super::super::SyncFault::WireVersion(mismatch)]
            );
            assert_eq!(client.state().await, SyncState::Disconnected);
        }
    }
}
