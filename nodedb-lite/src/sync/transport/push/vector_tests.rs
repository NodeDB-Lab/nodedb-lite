use super::*;
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};

use futures::Sink;
use nodedb_types::Namespace;
use nodedb_types::sync::wire::{AckStatus, VectorDeleteMsg, VectorInsertAckMsg, VectorInsertMsg};

use crate::sync::{PUSH_DRAIN_LIMIT, SyncConfig};
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

type AckFuture = Pin<Box<dyn Future<Output = ()> + Send>>;

pub(super) struct RecordingSink {
    pub(super) frames: Vec<SyncFrame>,
    pub(super) acknowledge: Option<Arc<dyn SyncDelegate>>,
    ack_client: Option<Arc<SyncClient>>,
    applied_override: Option<u64>,
    pending_ack: Option<AckFuture>,
    reject_send: bool,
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

    pub(super) fn vector_frames(&self) -> Vec<(SyncMessageType, u64, u64)> {
        self.frames
            .iter()
            .filter_map(|frame| match frame.msg_type {
                SyncMessageType::VectorInsert => {
                    let msg: VectorInsertMsg = frame.decode_body().unwrap();
                    Some((frame.msg_type, msg.batch_id, msg.seq))
                }
                SyncMessageType::VectorDelete => {
                    let msg: VectorDeleteMsg = frame.decode_body().unwrap();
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
            SyncMessageType::VectorInsert => {
                let msg: VectorInsertMsg = frame.decode_body().ok_or("invalid insert")?;
                Some((
                    Namespace::VectorInsertPending,
                    msg.batch_id,
                    msg.collection,
                    msg.seq,
                ))
            }
            SyncMessageType::VectorDelete => {
                let msg: VectorDeleteMsg = frame.decode_body().ok_or("invalid delete")?;
                Some((
                    Namespace::VectorDeletePending,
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
                        SyncMessageType::VectorInsertAck,
                        &VectorInsertAckMsg {
                            collection,
                            id: "one".into(),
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
                    crate::sync::transport::dispatch_acks::handle_vector_insert_ack(
                        &client, &delegate, &frame,
                    )
                    .await;
                } else {
                    delegate
                        .acknowledge_vector_operation(namespace, batch_id, &collection, applied_seq)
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

#[tokio::test]
async fn frames_preserve_insert_delete_insert_order() {
    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "same", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("vectors", "same", "").await.unwrap();
    queue
        .enqueue_insert("vectors", "same", vec![2.0], 1, "")
        .await
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.vector_frames(),
        vec![
            (SyncMessageType::VectorInsert, 1, 1),
            (SyncMessageType::VectorDelete, 2, 2),
            (SyncMessageType::VectorInsert, 3, 3),
        ]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn bounded_in_flight_prefix_blocks_later_delete() {
    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    for index in 0..PUSH_DRAIN_LIMIT {
        queue
            .enqueue_insert("vectors", &index.to_string(), vec![1.0], 1, "")
            .await
            .unwrap();
    }
    queue.enqueue_delete("vectors", "same", "").await.unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let frames = sink.lock().await.vector_frames();
    assert_eq!(frames.len(), PUSH_DRAIN_LIMIT);
    assert!(
        frames
            .iter()
            .all(|(kind, _, _)| *kind == SyncMessageType::VectorInsert)
    );
    delegate
        .acknowledge_vector_operation(Namespace::VectorInsertPending, 1, "vectors", 1)
        .await
        .unwrap();
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let frames = sink.lock().await.vector_frames();
    assert_eq!(frames.len(), PUSH_DRAIN_LIMIT + 1);
    assert_eq!(frames.last().unwrap().0, SyncMessageType::VectorDelete);
    db.shutdown().await;
}

#[tokio::test]
async fn ack_during_send_flush_retires_pre_registered_operation() {
    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("vectors", "one", "").await.unwrap();
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(sink.lock().await.vector_frames().len(), 2);
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 0);
    db.shutdown().await;
}

#[tokio::test]
async fn send_error_retains_stable_sequence_for_reconnect() {
    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    let mut recording = RecordingSink::new();
    recording.reject_send = true;
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_break());
    queue.clear_in_flight().await;
    let pending = delegate.pending_vector_operations().await.unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].seq(), 1);
    sink.lock().await.reject_send = false;
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.vector_frames(),
        vec![(SyncMessageType::VectorInsert, 1, 1)]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn nonconsuming_terminal_ack_preserves_pending_operation_and_halts_push() {
    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    let frame = SyncFrame::try_encode(
        SyncMessageType::VectorInsertAck,
        &VectorInsertAckMsg {
            collection: "vectors".into(),
            id: "one".into(),
            batch_id: 1,
            accepted: false,
            reject_reason: None,
            applied_seq: 0,
            status: AckStatus::Rejected {
                reason: "unconsumed refusal".into(),
            },
        },
    )
    .unwrap();
    crate::sync::transport::dispatch_acks::handle_vector_insert_ack(&client, &delegate, &frame)
        .await;
    assert!(client.is_fenced());
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    queue.clear_in_flight().await;
    let operation = delegate
        .pending_vector_operations()
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(operation.seq(), 1);
    db.shutdown().await;
}

/// A missing grant or a missing collection consumes the operation's seq on
/// Origin. Lite retires it, reports the refusal, keeps the session open, and
/// sends the next operation at the next seq.
#[tokio::test]
async fn a_grant_or_collection_refusal_retires_the_operation_and_reports_it() {
    use nodedb_types::sync::violation::ViolationType;

    for violation in [
        ViolationType::PermissionDenied,
        ViolationType::CollectionNotFound {
            collection: "vectors".into(),
        },
    ] {
        let (db, client, delegate) = fixture().await;
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let recorded = Arc::clone(&events);
        client.set_compensation_handler(Arc::new(move |event: crate::sync::CompensationEvent| {
            recorded.lock().unwrap().push(event);
        }));
        let queue = db.vector_outbound.as_ref().unwrap();
        queue
            .enqueue_insert("vectors", "one", vec![1.0], 1, "")
            .await
            .unwrap();
        let sink = Arc::new(Mutex::new(RecordingSink::new()));
        assert!(push(&client, &delegate, &sink).await.is_continue());
        let reason = violation.to_string();
        let frame = SyncFrame::try_encode(
            SyncMessageType::VectorInsertAck,
            &VectorInsertAckMsg {
                collection: "vectors".into(),
                id: "one".into(),
                batch_id: 1,
                accepted: false,
                reject_reason: Some(reason.clone()),
                applied_seq: 1,
                status: AckStatus::Rejected { reason },
            },
        )
        .unwrap();
        crate::sync::transport::dispatch::dispatch_frame(&client, &delegate, &frame).await;
        assert!(!client.is_fenced(), "{violation:?}");
        assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
        {
            let events = events.lock().unwrap();
            assert_eq!(events.len(), 1, "{violation:?}");
            assert_eq!(
                events[0].engine,
                nodedb_types::sync::wire::EngineKind::Vector
            );
            assert_eq!(events[0].mutation_id, 1);
            assert_eq!(events[0].document_id, "one");
            assert_eq!(events[0].hint, violation.to_compensation_hint());
        }

        queue
            .enqueue_insert("vectors", "two", vec![2.0], 1, "")
            .await
            .unwrap();
        assert!(push(&client, &delegate, &sink).await.is_continue());
        assert_eq!(
            sink.lock().await.vector_frames().last(),
            Some(&(SyncMessageType::VectorInsert, 2, 2))
        );
        db.shutdown().await;
    }
}

#[tokio::test]
async fn sequence_storage_rejection_stops_before_later_frames() {
    use crate::sync::outbound::vector::test_storage::InterruptedStorage;
    use std::sync::atomic::Ordering;

    let storage = InterruptedStorage::new().await;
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
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("vectors", "one", "").await.unwrap();
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    db.storage.mode.store(1, Ordering::SeqCst);
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(sink.lock().await.frames.is_empty());
    let operations = queue.drain_operations(2).await.unwrap();
    assert_eq!(operations.len(), 2);
    assert!(operations.iter().all(|operation| operation.seq() == 0));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    assert_eq!(
        sink.lock().await.vector_frames(),
        vec![
            (SyncMessageType::VectorInsert, 1, 1),
            (SyncMessageType::VectorDelete, 2, 2),
        ]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn pending_decode_error_preserves_record_and_sends_no_later_frames() {
    use crate::storage::engine::StorageEngine;

    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("vectors", "one", "").await.unwrap();
    let operation = queue.drain_operations(1).await.unwrap().pop().unwrap();
    let invalid = b"malformed vector pending";
    db.storage
        .put(operation.namespace(), operation.durable_key(), invalid)
        .await
        .unwrap();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(sink.lock().await.frames.is_empty());
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    assert_eq!(queue.pending_delete_count().await.unwrap(), 1);
    assert_eq!(
        db.storage
            .get(operation.namespace(), operation.durable_key())
            .await
            .unwrap()
            .unwrap(),
        invalid
    );
    db.shutdown().await;
}

#[tokio::test]
async fn terminal_ack_storage_rejection_keeps_in_flight_ownership_for_retry() {
    use crate::sync::outbound::vector::test_storage::InterruptedStorage;
    use std::sync::atomic::Ordering;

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
    let client = Arc::new(SyncClient::new(SyncConfig::new("ws://unused", "unused")));
    let delegate: Arc<dyn SyncDelegate> = db.clone();
    let sink = Arc::new(Mutex::new(RecordingSink::new()));
    assert!(push(&client, &delegate, &sink).await.is_continue());
    db.storage.mode.store(1, Ordering::SeqCst);
    assert!(
        delegate
            .acknowledge_vector_operation(Namespace::VectorInsertPending, 1, "vectors", 1)
            .await
            .is_err()
    );
    assert_eq!(queue.pending_insert_count().await.unwrap(), 1);
    assert!(queue.drain_operations(1).await.unwrap().is_empty());
    delegate
        .acknowledge_vector_operation(Namespace::VectorInsertPending, 1, "vectors", 1)
        .await
        .unwrap();
    assert_eq!(queue.pending_insert_count().await.unwrap(), 0);
    delegate
        .acknowledge_vector_operation(Namespace::VectorInsertPending, 1, "vectors", 1)
        .await
        .unwrap();
    db.shutdown().await;
}

#[tokio::test]
async fn immediate_nonconsuming_ack_stops_before_stamping_next_operation() {
    let (db, client, delegate) = fixture().await;
    let queue = db.vector_outbound.as_ref().unwrap();
    queue
        .enqueue_insert("vectors", "one", vec![1.0], 1, "")
        .await
        .unwrap();
    queue.enqueue_delete("vectors", "one", "").await.unwrap();
    let mut recording = RecordingSink::new();
    recording.acknowledge = Some(delegate.clone());
    recording.ack_client = Some(client.clone());
    recording.applied_override = Some(0);
    let sink = Arc::new(Mutex::new(recording));
    assert!(push(&client, &delegate, &sink).await.is_break());
    assert!(client.is_fenced());
    assert_eq!(
        sink.lock().await.vector_frames(),
        vec![(SyncMessageType::VectorInsert, 1, 1)]
    );
    queue.clear_in_flight().await;
    let operations = queue.drain_operations(2).await.unwrap();
    assert_eq!(operations[0].seq(), 1);
    assert_eq!(operations[1].seq(), 0);
    db.shutdown().await;
}
