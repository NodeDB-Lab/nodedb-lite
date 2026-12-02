//! Inbound frame receive loop and frame header decode.
//!
//! `receive_loop` reads `Message::Binary` frames off the WebSocket stream,
//! decodes the `SyncFrame` header, and hands each frame to `dispatch_frame`.
//! A message that fails a header check is logged with the session, the
//! message type byte and the length. An unknown message type skips the
//! frame: a newer Origin sends types this build does not know. Every other
//! header error closes the session, because the byte stream from Origin
//! cannot be trusted past it.

use std::sync::Arc;

use futures::StreamExt;
use tokio_tungstenite::tungstenite::Message;

use nodedb_types::sync::wire::{FrameDecodeError, SyncFrame};

use super::dispatch::dispatch_frame;
use crate::error::LiteError;
use crate::sync::client::SyncClient;
use crate::sync::delegate::SyncDelegate;

/// Receive and dispatch incoming frames from Origin.
///
/// Returns `Ok(())` on a close from Origin, and `Err` on a read error or a
/// frame header error that closes the session.
pub(super) async fn receive_loop<S>(
    client: &Arc<SyncClient>,
    delegate: &Arc<dyn SyncDelegate>,
    stream: &mut S,
) -> Result<(), LiteError>
where
    S: StreamExt<Item = Result<Message, tokio_tungstenite::tungstenite::Error>> + Unpin,
{
    while let Some(msg_result) = stream.next().await {
        let msg = msg_result.map_err(|e| LiteError::Sync {
            detail: format!("WebSocket read error: {e}"),
        })?;

        let bytes = match &msg {
            Message::Binary(b) => b.as_ref(),
            Message::Close(_) => return Ok(()),
            // Sync frames are binary. Control frames and text carry none.
            Message::Ping(_) | Message::Pong(_) | Message::Text(_) | Message::Frame(_) => continue,
        };

        if let Some(frame) = decode_frame(client, bytes).await? {
            dispatch_frame(client, delegate, &frame).await;
        }
    }

    Ok(())
}

/// What a session does with a message that fails a frame header check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeaderOutcome {
    /// The frame is skipped. The session continues.
    Skip,
    /// The session closes.
    Close,
}

/// The session outcome of a message that fails `error`'s check.
///
/// Only an unknown message type keeps the session.
pub(super) fn header_outcome(error: &FrameDecodeError) -> HeaderOutcome {
    match error {
        FrameDecodeError::UnknownMessageType { .. } => HeaderOutcome::Skip,
        FrameDecodeError::TooShort { .. }
        | FrameDecodeError::UnsupportedVersion { .. }
        | FrameDecodeError::LengthMismatch { .. }
        | FrameDecodeError::ChecksumMismatch { .. } => HeaderOutcome::Close,
    }
}

/// Decode `bytes` as a sync frame from Origin.
///
/// `Ok(None)` is a frame of an unknown message type, logged and skipped.
/// `Err` is any other header error, logged. The session closes with it.
pub(super) async fn decode_frame(
    client: &SyncClient,
    bytes: &[u8],
) -> Result<Option<SyncFrame>, LiteError> {
    let error = match SyncFrame::try_from_bytes(bytes) {
        Ok(frame) => return Ok(Some(frame)),
        Err(error) => error,
    };
    let outcome = header_outcome(&error);
    let closed = outcome == HeaderOutcome::Close;
    let session = client.session_id().await;
    tracing::warn!(
        session = session.as_deref().unwrap_or("none"),
        msg_type_code = ?bytes.get(1),
        data_len = bytes.len(),
        error = %error,
        closed,
        "sync: inbound message from Origin did not decode as a sync frame"
    );
    match outcome {
        HeaderOutcome::Skip => Ok(None),
        HeaderOutcome::Close => Err(LiteError::SyncFrame(error)),
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::wire::{SyncMessageType, TokenRefreshRequiredMsg};

    use super::*;
    use crate::sync::{SyncConfig, SyncFault};
    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

    async fn fixture() -> (Arc<NodeDbLite<PagedbStorageMem>>, Arc<SyncClient>) {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: true,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        // No token provider: a `TokenRefreshRequired` hint becomes a fault,
        // which shows that a frame reached dispatch.
        let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
        (db, client)
    }

    /// The wire bytes of a `TokenRefreshRequired` hint.
    fn hint_wire() -> Vec<u8> {
        SyncFrame::try_encode(
            SyncMessageType::TokenRefreshRequired,
            &TokenRefreshRequiredMsg {
                expires_in_secs: 30,
            },
        )
        .unwrap()
        .to_bytes()
    }

    async fn run(
        db: &Arc<NodeDbLite<PagedbStorageMem>>,
        client: &Arc<SyncClient>,
        messages: Vec<Vec<u8>>,
    ) -> Result<(), LiteError> {
        let delegate: Arc<dyn SyncDelegate> = db.clone();
        let mut stream = futures::stream::iter(
            messages
                .into_iter()
                .map(|bytes| {
                    Ok::<_, tokio_tungstenite::tungstenite::Error>(Message::Binary(bytes.into()))
                })
                .collect::<Vec<_>>(),
        );
        receive_loop(client, &delegate, &mut stream).await
    }

    async fn hint_reached_dispatch(client: &SyncClient) -> bool {
        client
            .sync_faults()
            .await
            .iter()
            .any(|fault| matches!(fault, SyncFault::TokenRefreshUnavailable { .. }))
    }

    #[tokio::test]
    async fn an_unknown_message_type_is_skipped_and_the_session_continues() {
        let (db, client) = fixture().await;
        let mut unknown = hint_wire();
        unknown[1] = 0xEE;
        assert_eq!(
            SyncFrame::try_from_bytes(&unknown).err(),
            Some(FrameDecodeError::UnknownMessageType { byte: 0xEE })
        );

        run(&db, &client, vec![unknown, hint_wire()]).await.unwrap();
        assert!(hint_reached_dispatch(&client).await);
        db.shutdown().await;
    }

    #[tokio::test]
    async fn a_checksum_mismatch_closes_the_session_with_the_error() {
        let (db, client) = fixture().await;
        let mut corrupt = hint_wire();
        let last = corrupt.len() - 1;
        corrupt[last] ^= 0xFF;

        let error = run(&db, &client, vec![corrupt, hint_wire()])
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            LiteError::SyncFrame(FrameDecodeError::ChecksumMismatch { .. })
        ));
        assert!(!hint_reached_dispatch(&client).await);
        db.shutdown().await;
    }

    #[tokio::test]
    async fn a_length_mismatch_closes_the_session_with_the_error() {
        let (db, client) = fixture().await;
        let wire = hint_wire();
        let truncated = wire[..wire.len() - 1].to_vec();
        let declared = wire.len() - SyncFrame::HEADER_SIZE;

        let error = run(&db, &client, vec![truncated, hint_wire()])
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            LiteError::SyncFrame(FrameDecodeError::LengthMismatch { declared: d, actual: a })
                if d == declared && a == declared - 1
        ));
        assert!(!hint_reached_dispatch(&client).await);
        db.shutdown().await;
    }

    #[test]
    fn only_an_unknown_message_type_keeps_the_session() {
        assert_eq!(
            header_outcome(&FrameDecodeError::UnknownMessageType { byte: 0xEE }),
            HeaderOutcome::Skip
        );
        for error in [
            FrameDecodeError::TooShort { len: 3 },
            FrameDecodeError::UnsupportedVersion { version: 9 },
            FrameDecodeError::LengthMismatch {
                declared: 8,
                actual: 2,
            },
            FrameDecodeError::ChecksumMismatch {
                expected: 1,
                actual: 2,
            },
        ] {
            assert_eq!(header_outcome(&error), HeaderOutcome::Close, "{error:?}");
        }
    }
}
