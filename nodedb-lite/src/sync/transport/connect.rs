//! WebSocket connect + handshake. One attempt per `connect_and_run` call;
//! retries are handled by the outer `run_sync_loop` with exponential backoff.

use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use tokio::sync::Mutex;
use tokio_tungstenite::tungstenite::Message;

use nodedb_types::sync::wire::{SyncFrame, SyncMessageType};

use super::inbound_body::decode_body;
use super::receive::{decode_frame, receive_loop};

/// How long the handshake waits for each frame Origin sends before its ack.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// What Lite does with a handshake frame whose body does not decode.
const HANDSHAKE_ENDS: &str = "handshake ends; the next connect replays every frame";
use super::push::{delta_push_loop, ping_loop};
use crate::error::LiteError;
use crate::sync::client::{SyncClient, SyncState};
use crate::sync::delegate::SyncDelegate;

static RUSTLS_INIT: std::sync::Once = std::sync::Once::new();

/// Install the ring crypto provider once per process for `wss://` connections.
// `ring` is chosen over `aws-lc-rs` to avoid CMake/NASM cross-compilation friction on mobile FFI targets.
#[allow(deprecated)]
fn ensure_rustls_provider() {
    RUSTLS_INIT.call_once(|| {
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

/// Single connection attempt: connect → handshake → message loop.
///
/// Returns `Ok(())` on a clean server-initiated close and `Err` for any
/// transport, handshake, or read error. Background push and ping tasks are
/// always cancelled before this function returns.
pub(super) async fn connect_and_run(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
) -> Result<(), LiteError> {
    if !client.config().allow_unauthenticated_trust_mode
        && client.current_token().await.is_empty()
        && client.config().token_provider.is_none()
        && !client.has_pending_manual_token().await
    {
        return Err(LiteError::Sync {
            detail: "sync requires a non-empty JWT token or token_provider \
                     (enable trust mode via SyncConfig::with_trust_mode(true))"
                .to_string(),
        });
    }

    // Reload durable producer identity so the outbound path has a valid
    // producer_id/accepted_epoch before the handshake is built. This is a
    // no-op on the very first connect (returns 0, 0) and a restore on
    // reconnect (returns the last values Origin assigned).
    let (persisted_producer_id, persisted_accepted_epoch) = delegate.load_producer_state().await;
    client
        .load_producer_state(persisted_producer_id, persisted_accepted_epoch)
        .await;

    // The handshake names the last watermark whose purges this replica
    // applied, so Origin replays every purge past it.
    client
        .set_server_watermark(delegate.load_server_watermark().await)
        .await;

    // The persisted shape set joins the shape manager once per process, and
    // the set as it stands is persisted again: every connect re-subscribes
    // it, so a restart loses no subscription. Serialized with
    // `subscribe_shape` / `unsubscribe_shape` so storage and live state
    // cannot diverge across awaits.
    {
        let _shape_guard = client.lock_shapes().await;
        client
            .adopt_persisted_shapes(delegate.load_shapes_unlocked().await)
            .await;
        if let Err(error) = delegate
            .persist_shapes_unlocked(&client.shape_definitions().await)
            .await
        {
            tracing::error!(%error, "shape set not persisted; a restart re-subscribes the earlier set");
        }
    }

    // The stored incarnations let this session tell a collection Origin
    // dropped and created again from one it still holds.
    client
        .load_incarnations(delegate.load_collection_incarnations().await)
        .await;

    for collection in delegate.pending_collection_reannouncements().await {
        client.forget_incarnation(&collection).await;
    }

    // Reset per-connection inbound state (shape LSN gaps, flow control).
    // The per-stream seq frontier (StreamSeqTracker) is NOT reset here —
    // it is loaded once from storage at startup and never cleared on reconnect
    // so outbound frame numbering resumes from the durable last_assigned.
    // The fenced flag is cleared so this attempt can push; if Origin still
    // fences the producer the flag will be set again on the first ack.
    client.reset_sequence_tracking().await;
    client.reset_flow_control().await;
    client.clear_fenced();

    // Reset the array push window: the new session announces every array's
    // schema again and re-sends every unconfirmed op from the queue head.
    // Ops held for the last session become sendable again.
    client.array_push().lock().await.reset();

    // Clear in-flight maps for all engine outbound queues. The durable entries
    // are still in storage; clearing in-flight makes them eligible for
    // re-drain → re-send → Origin deduplicates via its idempotent gate.
    delegate.clear_engine_in_flight().await;

    client.refresh_token_before_connect().await;
    if !client.config().allow_unauthenticated_trust_mode && client.current_token().await.is_empty()
    {
        return Err(LiteError::Sync {
            detail: "sync token is empty; token_provider returned no token before connect"
                .to_string(),
        });
    }

    ensure_rustls_provider();

    // ── Connect ──
    let (ws_stream, _response) = tokio_tungstenite::connect_async(&client.config().url)
        .await
        .map_err(|e| LiteError::Sync {
            detail: format!("WebSocket connect failed: {e}"),
        })?;

    let (mut sink, mut stream) = ws_stream.split();

    // ── Handshake ──
    let handshake = client.build_handshake(&delegate.sync_identity()).await;
    let frame = SyncFrame::try_encode(SyncMessageType::Handshake, &handshake).ok_or_else(|| {
        LiteError::Sync {
            detail: "failed to encode handshake frame".to_string(),
        }
    })?;
    sink.send(Message::Binary(frame.to_bytes().into()))
        .await
        .map_err(|e| LiteError::Sync {
            detail: format!("handshake send failed: {e}"),
        })?;

    // Origin sends the purge catch-up ahead of the ack. Each frame is
    // applied durably as it arrives. The ack's watermark is persisted only
    // after all of them, so a crash in between replays them.
    // An undecodable frame in the handshake ends the attempt with its error:
    // no purge is skipped, and the next handshake replays them all.
    let ack_frame = loop {
        let frame = read_handshake_frame(client, &mut stream).await?;
        match frame.msg_type {
            SyncMessageType::HandshakeAck => break frame,
            SyncMessageType::CollectionPurged => {
                let purge = decode_body::<nodedb_types::sync::wire::CollectionPurgedMsg>(
                    client,
                    &frame,
                    HANDSHAKE_ENDS,
                )
                .await?;
                super::dispatch_purge::apply_collection_purged(client, delegate, &purge).await?;
            }
            SyncMessageType::DatabaseResync => {
                let resync = decode_body::<nodedb_types::sync::wire::DatabaseResyncMsg>(
                    client,
                    &frame,
                    HANDSHAKE_ENDS,
                )
                .await?;
                super::dispatch_purge::apply_database_resync(client, delegate, &resync).await?;
            }
            other => {
                return Err(LiteError::Sync {
                    detail: format!("expected HandshakeAck, got {other:?}"),
                });
            }
        }
    };

    let ack = decode_body::<nodedb_types::sync::wire::HandshakeAckMsg>(
        client,
        &ack_frame,
        HANDSHAKE_ENDS,
    )
    .await?;

    if !client.handle_handshake_ack(&ack).await {
        return Err(LiteError::Sync {
            detail: format!("handshake rejected: {}", ack.error.unwrap_or_default()),
        });
    }

    // Origin holds a history under this `lite_id` that this instance's local
    // state diverged from — a restored backup, a rolled-back device, a cloned
    // store. Resuming the producer stream would push operations Origin cannot
    // order against what it already has, so the instance becomes a new
    // producer and re-announces its state under it. This must happen before
    // any delta is pushed, which is why it sits on the connect path rather
    // than being left to the application to notice in a log.
    if ack.fork_detected {
        tracing::warn!(
            session = %ack.session_id,
            "Origin reports this instance as forked — regenerating the producer identity"
        );
        delegate.regenerate_identity().await;
        // The identity that just changed is the one the accepted handshake was
        // built from, so this session is over: reconnecting presents the new
        // identity from the first frame.
        return Err(LiteError::Sync {
            detail: "producer identity regenerated after fork; reconnecting".to_string(),
        });
    }

    // Durably persist the server-assigned producer identity so it survives
    // process restart and is available on the next reconnect.
    delegate
        .persist_producer_state(ack.producer_id, ack.accepted_epoch)
        .await;

    // Every purge frame ahead of the ack is applied, so the ack's watermark
    // is the position the next handshake names. A failed write leaves the
    // earlier one, and the next handshake replays the same purges.
    match delegate
        .persist_server_watermark(ack.server_watermark)
        .await
    {
        Ok(()) => client.set_server_watermark(ack.server_watermark).await,
        Err(error) => tracing::error!(
            %error,
            watermark = ack.server_watermark,
            "sync watermark not persisted; the next handshake replays its purges"
        ),
    }

    // A new session holds no shape at Origin: the push loop subscribes every
    // shape, after the purge frames dropped what they named.
    client.owe_every_shape_subscribe().await;

    // Origin keeps no per-replica array cursor across sessions: each session
    // asks for every array it holds from its catch-up high-water mark, and
    // Origin answers with the missed ops (or a snapshot first when the mark
    // is below its GC boundary). The push loop sends these on its first tick,
    // under the same auth-pause gate as every other control frame.
    client
        .reset_array_catchups(delegate.begin_array_catchup())
        .await;

    // ── Message loop ──
    let sink = Arc::new(Mutex::new(sink));

    let push_sink = Arc::clone(&sink);
    let push_client = Arc::clone(client);
    let push_delegate = Arc::clone(delegate);
    let push_handle = tokio::spawn(async move {
        delta_push_loop(&push_client, &push_delegate, &push_sink).await;
    });

    let ping_sink = Arc::clone(&sink);
    let ping_client = Arc::clone(client);
    let ping_handle = tokio::spawn(async move {
        ping_loop(&ping_client, &ping_sink).await;
    });

    // Own the child handles in a drop guard: cancellation of this future
    // (abort from the FFI stop/close path) drops it and aborts both children.
    let mut children = AbortChildrenOnDrop {
        push: push_handle,
        ping: ping_handle,
    };

    // A stopped writer ends the session even when Origin keeps its socket open.
    let ended = tokio::select! {
        result = receive_loop(client, delegate, &mut stream) => SessionEnd::Received(result),
        result = &mut children.push => SessionEnd::Push(result),
        result = &mut children.ping => SessionEnd::Ping(result),
    };
    children.push.abort();
    children.ping.abort();
    // A completed JoinHandle cannot be polled twice. Join only the other children.
    let result = match ended {
        SessionEnd::Received(result) => {
            let _ = (&mut children.push).await;
            let _ = (&mut children.ping).await;
            result
        }
        SessionEnd::Push(result) => {
            let _ = (&mut children.ping).await;
            Err(child_stopped("push", result))
        }
        SessionEnd::Ping(result) => {
            let _ = (&mut children.push).await;
            Err(child_stopped("ping", result))
        }
    };

    client.set_state(SyncState::Disconnected).await;
    result
}

/// Read the next binary sync frame of the handshake. Each read waits at most
/// the handshake timeout.
///
/// A frame of an unknown message type is skipped, as in the receive loop.
/// Every other frame header error ends the handshake with it.
async fn read_handshake_frame<S>(
    client: &SyncClient,
    stream: &mut S,
) -> Result<SyncFrame, LiteError>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    loop {
        let msg = tokio::time::timeout(HANDSHAKE_TIMEOUT, stream.next())
            .await
            .map_err(|_| LiteError::Sync {
                detail: "handshake timeout".to_string(),
            })?
            .ok_or_else(|| LiteError::Sync {
                detail: "connection closed before handshake ack".to_string(),
            })?
            .map_err(|e| LiteError::Sync {
                detail: format!("handshake read error: {e}"),
            })?;
        let bytes = match &msg {
            Message::Binary(b) => b.as_ref(),
            Message::Text(_)
            | Message::Ping(_)
            | Message::Pong(_)
            | Message::Close(_)
            | Message::Frame(_) => {
                return Err(LiteError::Sync {
                    detail: "expected binary handshake ack".to_string(),
                });
            }
        };
        if let Some(frame) = decode_frame(client, bytes).await? {
            return Ok(frame);
        }
    }
}

/// Aborts every child task when dropped — including when the parent future is
/// cancelled mid-await, which skips the normal cleanup path above.
///
/// Without this, a cancelled `connect_and_run` detaches `delta_push_loop` and
/// `ping_loop` (their `JoinHandle`s drop), and the children keep polling the
/// sink and database after the caller considers the sync task quiescent.
struct AbortChildrenOnDrop {
    push: tokio::task::JoinHandle<()>,
    ping: tokio::task::JoinHandle<()>,
}

impl Drop for AbortChildrenOnDrop {
    fn drop(&mut self) {
        self.push.abort();
        self.ping.abort();
    }
}

enum SessionEnd {
    Received(Result<(), LiteError>),
    Push(Result<(), tokio::task::JoinError>),
    Ping(Result<(), tokio::task::JoinError>),
}

fn child_stopped(child: &str, result: Result<(), tokio::task::JoinError>) -> LiteError {
    LiteError::Sync {
        detail: match result {
            Ok(()) => format!("sync {child} task stopped; reconnecting"),
            Err(error) => format!("sync {child} task stopped: {error}; reconnecting"),
        },
    }
}

#[cfg(test)]
#[path = "connect_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "connect_auth_tests.rs"]
mod auth_tests;
