use super::*;
use futures::Sink;
use nodedb_types::sync::wire::{
    ColumnarDeleteMsg, ColumnarInsertMsg, KvPushMsg, TimeseriesPushMsg,
};
use std::{
    future::Future,
    pin::Pin,
    task::{Context, Poll},
};

type AckFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(super) struct RecordingSink {
    pub frames: Vec<SyncFrame>,
    pub acknowledge: Option<Arc<dyn SyncDelegate>>,
    pub reject_send: bool,
    pending_ack: Option<AckFuture>,
}

impl RecordingSink {
    pub fn new() -> Self {
        Self {
            frames: Vec::new(),
            acknowledge: None,
            reject_send: false,
            pending_ack: None,
        }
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
        let identity = match frame.msg_type {
            SyncMessageType::ColumnarInsert => {
                let msg: ColumnarInsertMsg = frame.decode_body().ok_or("invalid columnar frame")?;
                Some((0, msg.batch_id, msg.collection, msg.seq))
            }
            SyncMessageType::ColumnarDelete => {
                let msg: ColumnarDeleteMsg =
                    frame.decode_body().ok_or("invalid columnar delete frame")?;
                Some((0, msg.batch_id, msg.collection, msg.seq))
            }
            SyncMessageType::TimeseriesPush => {
                let msg: TimeseriesPushMsg =
                    frame.decode_body().ok_or("invalid timeseries frame")?;
                Some((1, msg.batch_id, msg.collection, msg.seq))
            }
            SyncMessageType::KvPush => {
                let msg: KvPushMsg = frame.decode_body().ok_or("invalid KV frame")?;
                Some((2, msg.batch_id, msg.collection, msg.seq))
            }
            _ => None,
        };
        if let (Some(delegate), Some((kind, id, collection, seq))) =
            (self.acknowledge.clone(), identity)
        {
            self.pending_ack = Some(Box::pin(async move {
                match kind {
                    0 => delegate
                        .acknowledge_columnar_batch(id, &collection, seq)
                        .await
                        .unwrap(),
                    1 => delegate
                        .acknowledge_timeseries_batch(id, &collection, seq)
                        .await
                        .unwrap(),
                    _ => delegate
                        .retire_kv_write(id, &collection, seq)
                        .await
                        .unwrap(),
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
