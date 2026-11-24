//! §7.5 — Reconnect + replay dedup + resumed progress.
//!
//! Verifies that:
//! - A Lite client can disconnect and reconnect to Origin.
//! - Replaying a mutation_id that Origin already processed is deduped (DeltaAck).
//! - Progress resumes: new mutations after reconnect are processed normally.
//!
//! Each test spawns its own Origin instance with a fresh temp data dir.

pub mod common;

use std::time::Duration;

use futures::{SinkExt, StreamExt};
use nodedb_lite::engine::crdt::CrdtEngine;
use nodedb_types::sync::wire::{DeltaPushMsg, SyncFrame, SyncMessageType};
use tokio_tungstenite::tungstenite::Message;

use common::origin::{OriginServer, announce_collection, connect_and_handshake};

async fn push_delta(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    collection: &str,
    doc_id: &str,
    delta: Vec<u8>,
    peer_id: u64,
    mutation_id: u64,
    collection_incarnation: nodedb_types::hlc::Hlc,
) -> SyncMessageType {
    // Origin checks CRC32C on every non-empty delta.
    let checksum = crc32c::crc32c(&delta);
    let msg = DeltaPushMsg {
        collection: collection.into(),
        document_id: doc_id.into(),
        delta,
        peer_id,
        mutation_id,
        checksum,
        valid_from_ms: None,
        valid_until_ms: None,
        interval_only: false,
        device_sent_ms: 0,
        producer_id: 0,
        epoch: 0,
        seq: 0,
        device_id: 0,
        delta_signature: [0u8; 32],
        collection_incarnation,
    };
    let bytes = SyncFrame::try_encode(SyncMessageType::DeltaPush, &msg)
        .expect("encode DeltaPush")
        .to_bytes();
    ws.send(Message::Binary(bytes.into()))
        .await
        .expect("send DeltaPush");

    // The sync channel is full-duplex: Origin may interleave server-initiated
    // frames (a `CollectionSchema` descriptor fan-out, a keepalive) ahead of
    // the ack for the push just sent. A real client demultiplexes by frame type
    // rather than assuming the next frame is its response, so skip anything
    // that is not a terminal outcome for this delta.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let resp = tokio::time::timeout_at(deadline, ws.next())
            .await
            .expect("timeout")
            .expect("stream closed")
            .expect("WebSocket read error");

        let Some(frame) = SyncFrame::from_bytes(resp.into_data().as_ref()) else {
            continue;
        };
        match frame.msg_type {
            SyncMessageType::DeltaAck | SyncMessageType::DeltaReject => return frame.msg_type,
            _ => continue,
        }
    }
}

// ── tests ─────────────────────────────────────────────────────────────────────

/// §7.5a — Reconnect and complete handshake after clean close.
#[tokio::test]
async fn reconnect_after_close() {
    let Some(_server) = OriginServer::try_spawn() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };

    {
        let mut ws = connect_and_handshake(_server.ws_url).await;
        let _ = ws.close(None).await;
    }

    let _ws = connect_and_handshake(_server.ws_url).await;
}

/// §7.5b — Reconnect latency is below 200 ms.
#[tokio::test]
async fn reconnect_latency_under_200ms() {
    let Some(_server) = OriginServer::try_spawn() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };

    let start = std::time::Instant::now();
    let _ws = connect_and_handshake(_server.ws_url).await;
    let elapsed = start.elapsed();

    assert!(
        elapsed.as_millis() < 200,
        "reconnect took {}ms — must be < 200ms",
        elapsed.as_millis()
    );
}

/// §7.5c — Replaying an unfenced delta after reconnect returns DeltaAck.
#[tokio::test]
async fn replay_dedup_returns_ack() {
    let Some(_server) = OriginServer::try_spawn() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let peer_id = 3001u64;

    let mut engine = CrdtEngine::new(peer_id).expect("create engine");
    engine
        .upsert(
            "reconnect_test",
            "doc-replay",
            &[("v", loro::LoroValue::I64(1))],
        )
        .expect("upsert");

    let delta_bytes = engine.pending_deltas()[0].delta_bytes.clone();

    // First connection: send the delta, receive ack.
    {
        let mut ws = connect_and_handshake(_server.ws_url).await;
        let incarnation = announce_collection(&mut ws, "reconnect_test").await;
        let msg_type = push_delta(
            &mut ws,
            "reconnect_test",
            "doc-replay",
            delta_bytes.clone(),
            peer_id,
            1,
            incarnation,
        )
        .await;
        assert_eq!(
            msg_type,
            SyncMessageType::DeltaAck,
            "first push must be acked"
        );
        let _ = ws.close(None).await;
    }

    // Let Origin finish closing the first session before reconnecting.
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Second connection: replay the same mutation_id — must also get DeltaAck.
    {
        let mut ws = connect_and_handshake(_server.ws_url).await;
        let incarnation = announce_collection(&mut ws, "reconnect_test").await;
        let msg_type = push_delta(
            &mut ws,
            "reconnect_test",
            "doc-replay",
            delta_bytes,
            peer_id,
            1, // same mutation_id
            incarnation,
        )
        .await;
        // Unfenced deltas use idempotent Loro merge across sessions.
        assert_eq!(
            msg_type,
            SyncMessageType::DeltaAck,
            "replay on fresh session must be acked (not error)"
        );
    }
}

/// §7.5d — New mutations after reconnect are processed normally.
#[tokio::test]
async fn new_mutations_after_reconnect_are_processed() {
    let Some(_server) = OriginServer::try_spawn() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };
    let peer_id = 3002u64;

    let mut engine = CrdtEngine::new(peer_id).expect("create engine");

    // First connection: push mutation 1.
    {
        engine
            .upsert(
                "reconnect_progress",
                "doc-1",
                &[("v", loro::LoroValue::I64(1))],
            )
            .expect("upsert");
        let delta_bytes = engine.pending_deltas()[0].delta_bytes.clone();

        let mut ws = connect_and_handshake(_server.ws_url).await;
        let incarnation = announce_collection(&mut ws, "reconnect_progress").await;
        let msg_type = push_delta(
            &mut ws,
            "reconnect_progress",
            "doc-1",
            delta_bytes,
            peer_id,
            1,
            incarnation,
        )
        .await;
        assert_eq!(msg_type, SyncMessageType::DeltaAck);
        let _ = ws.close(None).await;
    }

    // Second connection: push mutation 2.
    {
        engine
            .upsert(
                "reconnect_progress",
                "doc-2",
                &[("v", loro::LoroValue::I64(2))],
            )
            .expect("upsert");

        let pending = engine.pending_deltas();
        let delta_bytes = pending
            .iter()
            .find(|d| d.document_id == "doc-2")
            .map(|d| d.delta_bytes.clone())
            .expect("delta for doc-2");

        let mut ws = connect_and_handshake(_server.ws_url).await;
        let incarnation = announce_collection(&mut ws, "reconnect_progress").await;
        let msg_type = push_delta(
            &mut ws,
            "reconnect_progress",
            "doc-2",
            delta_bytes,
            peer_id,
            2,
            incarnation,
        )
        .await;
        assert_eq!(
            msg_type,
            SyncMessageType::DeltaAck,
            "new mutation after reconnect must be acked"
        );
    }
}

/// §7.5e — Origin remains healthy after abrupt disconnect (no close frame).
#[tokio::test]
async fn origin_accepts_connection_after_previous_drops() {
    let Some(_server) = OriginServer::try_spawn() else {
        eprintln!("SKIP: Origin binary unavailable (set NODEDB_BIN or run via `cargo nextest`)");
        return;
    };

    {
        let _ws = connect_and_handshake(_server.ws_url).await;
        // _ws dropped without Close frame — abrupt disconnect.
    }

    tokio::time::sleep(Duration::from_millis(100)).await;

    let _ws = connect_and_handshake(_server.ws_url).await;
}
