//! Decode of an inbound sync frame body from Origin.
//!
//! Every consumer of a frame from Origin decodes its body through
//! [`decode_body`]. An undecodable body is logged once, at the site that
//! detects it, with the session, the message type and the body length. The
//! log never carries the body bytes, because they hold row data. The caller
//! takes the action the message's role needs.

use nodedb_types::sync::wire::SyncFrame;

use crate::error::LiteError;
use crate::sync::client::SyncClient;

/// Decode `frame`'s body, or log why it does not decode.
///
/// `outcome` states what Lite does with the undecodable frame. The log line
/// carries it. The error carries the message type and the decode error.
pub(super) async fn decode_body<T: zerompk::FromMessagePackOwned>(
    client: &SyncClient,
    frame: &SyncFrame,
    outcome: &str,
) -> Result<T, LiteError> {
    let source = match frame.try_decode_body::<T>() {
        Ok(msg) => return Ok(msg),
        Err(source) => source,
    };
    let session = client.session_id().await;
    tracing::warn!(
        session = session.as_deref().unwrap_or("none"),
        msg_type = ?frame.msg_type,
        body_len = frame.body.len(),
        error = %source,
        outcome,
        "sync: inbound frame body from Origin did not decode"
    );
    Err(LiteError::SyncBody {
        msg_type: frame.msg_type,
        source,
    })
}

#[cfg(test)]
mod tests {
    use nodedb_types::sync::wire::{PingPongMsg, SyncMessageType};

    use super::*;
    use crate::sync::SyncConfig;

    #[tokio::test]
    async fn an_undecodable_body_keeps_its_message_type_and_error() {
        let client = SyncClient::new(SyncConfig::new("ws://unused", "unused"));
        // 0xc1 is the one MessagePack marker no encoder writes.
        let frame = {
            let mut frame = SyncFrame::new_msgpack(SyncMessageType::PingPong, &())
                .expect("an empty body encodes");
            frame.body = vec![0xc1];
            frame
        };
        let error = decode_body::<PingPongMsg>(&client, &frame, "frame ignored")
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            LiteError::SyncBody {
                msg_type: SyncMessageType::PingPong,
                ..
            }
        ));
    }
}
