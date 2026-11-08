use super::*;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Sink;
use nodedb_types::Namespace;
use nodedb_types::sync::wire::{AckStatus, FtsDeleteMsg, FtsIndexAckMsg, FtsIndexMsg};

use crate::sync::SyncConfig;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

type AckFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(super) struct RecordingSink {
    pub(super) frames: Vec<SyncFrame>,
    pub(super) acknowledge: Option<Arc<dyn SyncDelegate>>,
    pub(super) ack_client: Option<Arc<SyncClient>>,
    pub(super) applied_override: Option<u64>,
    pending_ack: Option<AckFuture>,
    pub(super) reject_send: bool,
}

impl RecordingSink {
    pub(super) fn new() -> Self {
        Self {
            frames: Vec::new(),
            acknowledge: None,
            ack_client: None,
            applied_override: None,
            pending_ack: None,
            reject_send: false,
        }
    }

    pub(super) fn fts_frames(&self) -> Vec<(SyncMessageType, u64, u64)> {
        self.frames
            .iter()
            .filter_map(|frame| match frame.msg_type {
                SyncMessageType::FtsIndex => {
                    let msg: FtsIndexMsg = frame.decode_body().unwrap();
                    Some((frame.msg_type, msg.batch_id, msg.seq))
                }
                SyncMessageType::FtsDelete => {
                    let msg: FtsDeleteMsg = frame.decode_body().unwrap();
                    Some((frame.msg_type, msg.batch_id, msg.seq))
                }
                _ => None,
            })
            .collect()
    }
}

impl Sink<Message> for RecordingSink {
    type Error = &'static str;

    fn poll_ready(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn start_send(mut self: Pin<&mut Self>, message: Message) -> Result<(), Self::Error> {
        if self.reject_send {
            return Err("send rejected");
        }
        let Message::Binary(bytes) = message else {
            return Err("expected binary frame");
        };
        let frame = SyncFrame::from_bytes(&bytes).ok_or("invalid frame")?;
        let ack = match frame.msg_type {
            SyncMessageType::FtsIndex => {
                let msg: FtsIndexMsg = frame.decode_body().ok_or("invalid insert")?;
                Some((
                    Namespace::FtsIndexPending,
                    msg.batch_id,
                    msg.collection,
                    msg.seq,
                ))
            }
            SyncMessageType::FtsDelete => {
                let msg: FtsDeleteMsg = frame.decode_body().ok_or("invalid delete")?;
                Some((
                    Namespace::FtsDeletePending,
                    msg.batch_id,
                    msg.collection,
                    msg.seq,
                ))
            }
            _ => None,
        };
        if let (Some(delegate), Some((namespace, batch_id, collection, seq))) =
            (self.acknowledge.clone(), ack)
        {
            let ack_client = self.ack_client.clone();
            let applied_seq = self.applied_override.unwrap_or(seq);
            self.pending_ack = Some(Box::pin(async move {
                if let Some(client) = ack_client {
                    let frame = SyncFrame::try_encode(
                        SyncMessageType::FtsIndexAck,
                        &FtsIndexAckMsg {
                            collection,
                            doc_id: "one".into(),
                            batch_id,
                            accepted: false,
                            reject_reason: None,
                            applied_seq,
                            status: AckStatus::Rejected {
                                reason: "unconsumed refusal".into(),
                            },
                        },
                    )
                    .unwrap();
                    crate::sync::transport::dispatch_acks::handle_fts_index_ack(
                        &client, &delegate, &frame,
                    )
                    .await;
                } else {
                    delegate
                        .acknowledge_fts_operation(namespace, batch_id, &collection, applied_seq)
                        .await
                        .unwrap();
                }
            }));
        }
        self.frames.push(frame);
        Ok(())
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        if let Some(ack) = self.pending_ack.as_mut() {
            if ack.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            self.pending_ack = None;
        }
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.poll_flush(cx)
    }
}

pub(super) async fn fixture() -> (
    Arc<NodeDbLite<PagedbStorageMem>>,
    Arc<SyncClient>,
    Arc<dyn SyncDelegate>,
) {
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
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    client.load_producer_state(7, 1).await;
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    (db, client, delegate)
}
