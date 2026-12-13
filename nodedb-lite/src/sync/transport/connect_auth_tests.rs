use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb_types::sync::shape::{ShapeDefinition, ShapeType};
use nodedb_types::sync::wire::{
    AckStatus, HandshakeAckMsg, HandshakeMsg, SYNC_WIRE_VERSION, ShapeUnsubscribeMsg, SyncFrame,
    SyncMessageType, TokenRefreshAckMsg, TokenRefreshMsg, VectorInsertAckMsg, VectorInsertMsg,
};
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

use super::{connect_and_run, ensure_rustls_provider};
use crate::sync::client::TokenProvider;
use crate::sync::{SyncClient, SyncConfig, SyncDelegate};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

const WAIT: Duration = Duration::from_secs(5);

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

async fn next_frame(socket: &mut WebSocketStream<TcpStream>) -> SyncFrame {
    tokio::time::timeout(WAIT, async {
        loop {
            match socket.next().await.unwrap().unwrap() {
                Message::Binary(bytes) => {
                    let frame = SyncFrame::from_bytes(&bytes).unwrap();
                    if frame.msg_type != SyncMessageType::PingPong {
                        return frame;
                    }
                }
                Message::Close(_) => panic!("client closed before expected frame"),
                _ => {}
            }
        }
    })
    .await
    .unwrap()
}

async fn accept_handshake(listener: &TcpListener) -> (WebSocketStream<TcpStream>, HandshakeMsg) {
    let (stream, _) = tokio::time::timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    let frame = next_frame(&mut socket).await;
    assert_eq!(frame.msg_type, SyncMessageType::Handshake);
    let hs: HandshakeMsg = frame.decode_body().unwrap();
    let ack = HandshakeAckMsg {
        success: true,
        session_id: "auth-session".into(),
        server_clock: Default::default(),
        error: None,
        fork_detected: false,
        server_wire_version: SYNC_WIRE_VERSION,
        producer_id: 1,
        accepted_epoch: 1,
        delta_signing_key: [0; 32],
        server_watermark: 0,
    };
    let frame = SyncFrame::try_encode(SyncMessageType::HandshakeAck, &ack).unwrap();
    socket
        .send(Message::Binary(frame.to_bytes().into()))
        .await
        .unwrap();
    (socket, hs)
}

#[tokio::test]
async fn push_paused_for_auth_keeps_ws_alive_until_token_refresh_ack() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/sync", listener.local_addr().unwrap());
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "v1", vec![1.0], 1, "")
        .await
        .unwrap();

    let provider: TokenProvider = Arc::new(|| Box::pin(async { Some("refreshed-jwt".into()) }));
    let mut config = SyncConfig::new(url, "initial-jwt").with_token_provider(provider, 0);
    config.min_backoff = Duration::from_millis(20);
    config.max_backoff = Duration::from_millis(40);
    config.ping_interval = Duration::from_secs(60);

    let client = Arc::new(SyncClient::new(config));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let runner = AbortOnDrop(tokio::spawn(crate::sync::run_sync_loop(
        Arc::clone(&client),
        delegate,
    )));

    let (mut socket, hs) = accept_handshake(&listener).await;
    assert_eq!(hs.jwt_token, "initial-jwt");

    // First push arrives on the socket; reject with token_expired to pause push.
    let frame = next_frame(&mut socket).await;
    assert_eq!(frame.msg_type, SyncMessageType::VectorInsert);
    let v1: VectorInsertMsg = frame.decode_body().unwrap();
    assert_eq!(v1.id, "v1");

    let reject_ack = VectorInsertAckMsg {
        collection: v1.collection,
        id: v1.id,
        batch_id: v1.batch_id,
        accepted: false,
        reject_reason: Some("token_expired".into()),
        applied_seq: v1.seq,
        status: AckStatus::Rejected {
            reason: "token_expired".into(),
        },
    };
    let ack_frame = SyncFrame::try_encode(SyncMessageType::VectorInsertAck, &reject_ack).unwrap();
    socket
        .send(Message::Binary(ack_frame.to_bytes().into()))
        .await
        .unwrap();

    // Enqueue a second write while paused; it must wait until TokenRefreshAck arrives.
    queue
        .enqueue_insert("vectors", "v2", vec![2.0], 2, "")
        .await
        .unwrap();

    // Client sends TokenRefresh on the SAME WebSocket without disconnecting.
    let refresh_frame = next_frame(&mut socket).await;
    assert_eq!(refresh_frame.msg_type, SyncMessageType::TokenRefresh);
    let refresh_msg: TokenRefreshMsg = refresh_frame.decode_body().unwrap();
    assert_eq!(refresh_msg.new_token, "refreshed-jwt");
    assert!(client.is_push_paused_for_auth().await);

    // No reconnect attempt occurred while paused.
    assert!(
        tokio::time::timeout(Duration::from_millis(250), listener.accept())
            .await
            .is_err(),
        "WS connection must stay alive while push_paused_for_auth awaits TokenRefreshAck"
    );

    // Send TokenRefreshAck on the SAME socket; v2 pushes immediately on the same socket.
    let refresh_ack = TokenRefreshAckMsg {
        success: true,
        expires_in_secs: 3600,
        error: None,
    };
    let refresh_ack_frame =
        SyncFrame::try_encode(SyncMessageType::TokenRefreshAck, &refresh_ack).unwrap();
    socket
        .send(Message::Binary(refresh_ack_frame.to_bytes().into()))
        .await
        .unwrap();

    let v2_frame = next_frame(&mut socket).await;
    assert_eq!(v2_frame.msg_type, SyncMessageType::VectorInsert);
    let v2: VectorInsertMsg = v2_frame.decode_body().unwrap();
    assert_eq!(v2.id, "v2");
    assert!(!client.is_push_paused_for_auth().await);
    assert_eq!(client.current_token().await, "refreshed-jwt");

    let v2_ack = VectorInsertAckMsg {
        collection: v2.collection,
        id: v2.id,
        batch_id: v2.batch_id,
        accepted: true,
        reject_reason: None,
        applied_seq: v2.seq,
        status: AckStatus::Applied,
    };
    let v2_ack_frame = SyncFrame::try_encode(SyncMessageType::VectorInsertAck, &v2_ack).unwrap();
    socket
        .send(Message::Binary(v2_ack_frame.to_bytes().into()))
        .await
        .unwrap();

    tokio::time::timeout(WAIT, async {
        while queue.pending_insert_count().await.unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    drop(runner);
    db.shutdown().await;
}

#[tokio::test]
async fn pre_reconnect_token_provider_refresh_used_in_next_handshake() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/sync", listener.local_addr().unwrap());
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_c = Arc::clone(&calls);
    let provider: TokenProvider = Arc::new(move || {
        let n = calls_c.fetch_add(1, Ordering::SeqCst) + 1;
        Box::pin(async move { Some(format!("fresh-jwt-{n}")) })
    });
    let mut config = SyncConfig::new(url, "stale-jwt").with_token_provider(provider, 0);
    config.min_backoff = Duration::from_millis(10);
    config.max_backoff = Duration::from_millis(20);
    config.ping_interval = Duration::from_secs(60);

    let client = Arc::new(SyncClient::new(config));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let runner = AbortOnDrop(tokio::spawn(crate::sync::run_sync_loop(
        Arc::clone(&client),
        delegate,
    )));

    // First attempt: reject handshake so handshake_auth_rejected is set.
    let (stream1, _) = tokio::time::timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut ws1 = tokio_tungstenite::accept_async(stream1).await.unwrap();
    let hs1_frame = next_frame(&mut ws1).await;
    let hs1: HandshakeMsg = hs1_frame.decode_body().unwrap();
    assert_eq!(hs1.jwt_token, "stale-jwt");
    let reject = HandshakeAckMsg {
        success: false,
        session_id: String::new(),
        server_clock: Default::default(),
        error: Some("token expired".into()),
        fork_detected: false,
        server_wire_version: SYNC_WIRE_VERSION,
        producer_id: 0,
        accepted_epoch: 0,
        delta_signing_key: [0; 32],
        server_watermark: 0,
    };
    let reject_frame = SyncFrame::try_encode(SyncMessageType::HandshakeAck, &reject).unwrap();
    ws1.send(Message::Binary(reject_frame.to_bytes().into()))
        .await
        .unwrap();
    drop(ws1);

    // Second attempt: pre-reconnect refresh updates current_token before Handshake.
    let (mut ws2, hs2) = accept_handshake(&listener).await;
    assert_eq!(hs2.jwt_token, "fresh-jwt-1");
    assert_eq!(client.current_token().await, "fresh-jwt-1");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let _ = ws2.close(None).await;
    drop(runner);
    db.shutdown().await;
}

#[tokio::test]
async fn empty_token_without_trust_mode_fails_closed_before_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/sync", listener.local_addr().unwrap());
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let delegate: Arc<dyn SyncDelegate> = db.clone();

    let client = Arc::new(SyncClient::new(SyncConfig::new(&url, "")));
    let err = connect_and_run(&client, &delegate)
        .await
        .expect_err("empty token without trust mode must fail closed");
    assert!(
        err.to_string().contains("JWT token"),
        "unexpected error: {err}"
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(80), listener.accept())
            .await
            .is_err(),
        "fail-closed connect_and_run must not open a TCP connection"
    );

    // Opting into trust mode allows the connection attempt and sends Handshake.
    let trust_client = Arc::new(SyncClient::new(
        SyncConfig::new(&url, "").with_trust_mode(true),
    ));
    let trust_delegate = Arc::clone(&delegate);
    let task = AbortOnDrop(tokio::spawn(async move {
        let _ = connect_and_run(&trust_client, &trust_delegate).await;
    }));
    let (mut ws, hs) = accept_handshake(&listener).await;
    assert_eq!(hs.jwt_token, "");
    let _ = ws.close(None).await;
    drop(task);
    db.shutdown().await;
}

#[tokio::test]
async fn ensure_rustls_provider_and_wss_handshake_start_tls() {
    ensure_rustls_provider();
    ensure_rustls_provider();
    assert!(
        rustls::crypto::CryptoProvider::get_default().is_some(),
        "ring crypto provider must be installed"
    );

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let url = format!("wss://{addr}/sync");
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let client = Arc::new(SyncClient::new(SyncConfig::new(url, "wss-jwt")));

    let connect_fut = tokio::spawn(async move { connect_and_run(&client, &delegate).await });

    let (mut stream, _) = tokio::time::timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut header = [0u8; 3];
    tokio::time::timeout(WAIT, stream.read_exact(&mut header))
        .await
        .unwrap()
        .unwrap();
    // TLS record header: ContentType::Handshake (0x16), legacy TLS version (0x03 0x01..=0x03).
    assert_eq!(header[0], 0x16, "expected TLS handshake record for wss://");
    assert_eq!(header[1], 0x03, "expected TLS major version 3 for wss://");
    drop(stream);

    let res = connect_fut.await.unwrap();
    assert!(res.is_err());
    db.shutdown().await;
}

#[tokio::test]
async fn live_shape_unsubscribe_sends_shape_unsubscribe_frame() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/sync", listener.local_addr().unwrap());
    let db = NodeDbLite::open_with_config(
        PagedbStorageMem::open_in_memory().await.unwrap(),
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .unwrap();

    let shape = ShapeDefinition {
        shape_id: "s-live".into(),
        tenant_id: 1,
        shape_type: ShapeType::Document {
            collection: "orders".into(),
            predicate: Vec::new(),
        },
        description: String::new(),
        field_filter: vec![],
    };
    db.subscribe_shape(shape).await.unwrap();

    let mut config = SyncConfig::new(url, "jwt");
    config.ping_interval = Duration::from_secs(60);
    let client = db.start_sync(config).unwrap().expect("sync started");

    let (mut socket, _hs) = accept_handshake(&listener).await;
    let sub_frame = next_frame(&mut socket).await;
    assert_eq!(sub_frame.msg_type, SyncMessageType::ShapeSubscribe);

    assert!(db.unsubscribe_shape("s-live").await.unwrap());
    let unsub_frame = next_frame(&mut socket).await;
    assert_eq!(unsub_frame.msg_type, SyncMessageType::ShapeUnsubscribe);
    let unsub_msg: ShapeUnsubscribeMsg = unsub_frame.decode_body().unwrap();
    assert_eq!(unsub_msg.shape_id, "s-live");
    assert!(!client.shapes().lock().await.is_subscribed("s-live"));

    db.shutdown().await;
}
