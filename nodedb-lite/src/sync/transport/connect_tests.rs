use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb_types::sync::wire::{
    AckStatus, HandshakeAckMsg, SYNC_WIRE_VERSION, SyncFrame, SyncMessageType, VectorInsertAckMsg,
    VectorInsertMsg,
};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::{WebSocketStream, tungstenite::Message};

use crate::sync::{
    SyncClient, SyncConfig, SyncDelegate, outbound::vector::test_storage::InterruptedStorage,
};
use crate::{LiteConfig, NodeDbLite};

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

async fn accept(listener: &TcpListener) -> WebSocketStream<TcpStream> {
    let (stream, _) = tokio::time::timeout(WAIT, listener.accept())
        .await
        .unwrap()
        .unwrap();
    let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
    assert_eq!(
        next_frame(&mut socket).await.msg_type,
        SyncMessageType::Handshake
    );
    let ack = HandshakeAckMsg {
        success: true,
        session_id: "vector-reconnect".into(),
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
    socket
}

#[tokio::test]
async fn stopped_push_reconnects_while_origin_keeps_prior_socket_open() {
    reconnect_after_storage_error(false).await;
}

#[tokio::test]
async fn rejected_ack_write_reconnects_and_retries_while_prior_socket_stays_open() {
    reconnect_after_storage_error(true).await;
}

async fn reconnect_after_storage_error(reject_ack: bool) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/sync", listener.local_addr().unwrap());
    let db = NodeDbLite::open_with_config(
        InterruptedStorage::new().await,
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
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    if !reject_ack {
        db.storage.mode.store(1, Ordering::SeqCst);
    }
    let mut config = SyncConfig::new(url, "test");
    config.min_backoff = Duration::from_millis(5);
    config.max_backoff = Duration::from_millis(10);
    config.ping_interval = Duration::from_secs(60);
    let client = Arc::new(SyncClient::new(config));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let runner = AbortOnDrop(tokio::spawn(crate::sync::run_sync_loop(client, delegate)));
    let mut first_socket = accept(&listener).await;
    if reject_ack {
        let frame = next_frame(&mut first_socket).await;
        assert_eq!(frame.msg_type, SyncMessageType::VectorInsert);
        let msg: VectorInsertMsg = frame.decode_body().unwrap();
        assert_eq!(msg.seq, 1);
        db.storage.mode.store(1, Ordering::SeqCst);
        let ack = VectorInsertAckMsg {
            collection: msg.collection,
            id: msg.id,
            batch_id: msg.batch_id,
            accepted: true,
            reject_reason: None,
            applied_seq: msg.seq,
            status: AckStatus::Applied,
        };
        let frame = SyncFrame::try_encode(SyncMessageType::VectorInsertAck, &ack).unwrap();
        first_socket
            .send(Message::Binary(frame.to_bytes().into()))
            .await
            .unwrap();
    }
    // Origin leaves this socket open. Only supervision of the stopped push task
    // can end the first session and permit another connection.
    let mut second_socket = accept(&listener).await;
    let frame = next_frame(&mut second_socket).await;
    assert_eq!(frame.msg_type, SyncMessageType::VectorInsert);
    let msg: VectorInsertMsg = frame.decode_body().unwrap();
    assert_eq!(msg.id, "one");
    assert_eq!(msg.seq, 1);
    let ack = VectorInsertAckMsg {
        collection: msg.collection,
        id: msg.id,
        batch_id: msg.batch_id,
        accepted: true,
        reject_reason: None,
        applied_seq: msg.seq,
        status: AckStatus::Applied,
    };
    let frame = SyncFrame::try_encode(SyncMessageType::VectorInsertAck, &ack).unwrap();
    second_socket
        .send(Message::Binary(frame.to_bytes().into()))
        .await
        .unwrap();
    tokio::time::timeout(WAIT, async {
        while queue.pending_insert_count().await.unwrap() != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    drop(first_socket);
    drop(runner);
    db.shutdown().await;
}
