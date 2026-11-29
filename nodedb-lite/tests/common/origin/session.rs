// SPDX-License-Identifier: Apache-2.0

//! Typed producer sessions for real Origin integration tests.

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb_types::sync::wire::{
    CollectionResyncMsg, HandshakeAckMsg, HandshakeMsg, SYNC_WIRE_VERSION, SyncFrame,
    SyncMessageType,
};
use tokio_tungstenite::tungstenite::Message;

use super::OriginWs;

const RESPONSE_TIMEOUT: Duration = Duration::from_secs(10);

/// The definition families Origin resyncs to a tenant admin at every
/// connect. The trust-mode test identity is a tenant admin.
const ADMIN_FAMILIES: [&str; 3] = ["_alert_rules", "_retention_policies", "_schedules"];

pub struct OriginSession {
    pub ack: HandshakeAckMsg,
    socket: OriginWs,
}

impl OriginSession {
    pub async fn connect(url: &str, lite_id: &str, epoch: u64) -> Self {
        let (mut socket, _) = tokio_tungstenite::connect_async(url)
            .await
            .unwrap_or_else(|error| panic!("connect to Origin at {url}: {error}"));
        let hello = HandshakeMsg {
            jwt_token: String::new(),
            vector_clock: Default::default(),
            subscribed_shapes: Vec::new(),
            client_version: "interop-test".into(),
            lite_id: lite_id.into(),
            epoch,
            wire_version: SYNC_WIRE_VERSION,
            last_server_watermark: 0,
        };
        send(&mut socket, SyncMessageType::Handshake, &hello).await;
        let ack: HandshakeAckMsg = next_of(&mut socket, SyncMessageType::HandshakeAck).await;
        assert!(ack.success, "Origin refused handshake: {:?}", ack.error);
        assert_eq!(ack.server_wire_version, SYNC_WIRE_VERSION);
        drain_admin_resyncs(&mut socket).await;
        Self { ack, socket }
    }

    pub async fn send<T: zerompk::ToMessagePack>(&mut self, kind: SyncMessageType, body: &T) {
        send(&mut self.socket, kind, body).await;
    }

    pub async fn next_of<T: zerompk::FromMessagePackOwned>(&mut self, kind: SyncMessageType) -> T {
        next_of(&mut self.socket, kind).await
    }

    pub async fn close(mut self) {
        self.socket.close(None).await.expect("close Origin session");
    }

    pub fn into_socket(self) -> OriginWs {
        self.socket
    }
}

/// Read the connect-time resync of every admin family, so a test reads its
/// own frames next. Origin sends the three before any answer to the
/// session's first request.
async fn drain_admin_resyncs(socket: &mut OriginWs) {
    let mut pending: Vec<&str> = ADMIN_FAMILIES.to_vec();
    while !pending.is_empty() {
        let resync: CollectionResyncMsg = next_of(socket, SyncMessageType::CollectionResync).await;
        pending.retain(|family| *family != resync.collection);
    }
}

async fn send<T: zerompk::ToMessagePack>(socket: &mut OriginWs, kind: SyncMessageType, body: &T) {
    let frame =
        SyncFrame::try_encode(kind, body).unwrap_or_else(|| panic!("encode {kind:?} frame"));
    socket
        .send(Message::Binary(frame.to_bytes().into()))
        .await
        .unwrap_or_else(|error| panic!("send {kind:?} frame: {error}"));
}

async fn next_of<T: zerompk::FromMessagePackOwned>(
    socket: &mut OriginWs,
    kind: SyncMessageType,
) -> T {
    let deadline = tokio::time::Instant::now() + RESPONSE_TIMEOUT;
    loop {
        let message = tokio::time::timeout_at(deadline, socket.next())
            .await
            .unwrap_or_else(|_| panic!("Origin sent no {kind:?} within {RESPONSE_TIMEOUT:?}"))
            .expect("Origin closed before the expected frame")
            .expect("read Origin frame");
        let Message::Binary(bytes) = message else {
            continue;
        };
        let frame = SyncFrame::from_bytes(&bytes).expect("decode Origin frame");
        if frame.msg_type == kind {
            return frame
                .decode_body()
                .unwrap_or_else(|| panic!("decode {kind:?} frame body"));
        }
    }
}
