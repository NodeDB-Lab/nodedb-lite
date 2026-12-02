//! Owned sequence stamps and exact ACK retirement under queue admission.

use super::{
    codec::{self, PendingPayload, invalid},
    state::DurableOutboundQueue,
};
use crate::{
    error::LiteError,
    nodedb::LockExt,
    storage::engine::{StorageEngine, WriteOp},
    sync::stream_seq::{PendingRetirement, PendingStamp, StreamSeqTracker},
};
use nodedb_types::sync::wire::{EngineKind, stream_id_for};

impl<S: StorageEngine> DurableOutboundQueue<S> {
    pub(crate) async fn stamp<T: PendingPayload>(
        &self,
        tracker: &StreamSeqTracker<S>,
        kind: EngineKind,
        key: &[u8],
        expected: &T,
    ) -> Result<PendingStamp, LiteError> {
        let lease = self.enter().await?;
        let key = key.to_vec();
        let entry = codec::checked::<T>(key.clone(), expected.encode()?)?;
        let stream = stream_id_for(kind, &entry.collection);
        let expected = expected.clone();
        let tracker = tracker.clone();
        let queue = self.clone();
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _lease = lease;
            let mut fence = MutationFence::new(queue.clone());
            let checked_key = key.clone();
            let identity = expected.clone();
            let result = tracker
                .stamp_pending(
                    stream,
                    queue.namespace,
                    key,
                    move |seq| {
                        let mut value = expected.clone();
                        value.set_seq(seq);
                        value.encode()
                    },
                    |payload| Ok(T::decode(payload)?.seq()),
                )
                .await;
            let unknown = matches!(&result, Err(LiteError::JoinError { .. }))
                || (result.is_err() && tracker.check_stream(stream).await.is_err());
            let changed = if matches!(
                &result,
                Err(LiteError::Corrupted { .. } | LiteError::Sync { .. })
            ) && !unknown
            {
                match queue.storage.get(queue.namespace, &checked_key).await {
                    Ok(Some(actual)) => match T::decode(&actual) {
                        Ok(decoded) => {
                            let mut identity = identity;
                            identity.set_seq(decoded.seq());
                            match identity.encode() {
                                Ok(expected) => expected != actual,
                                Err(_) => true,
                            }
                        }
                        Err(_) => true,
                    },
                    Ok(None) => false,
                    Err(_) => true,
                }
            } else {
                false
            };
            if unknown || changed {
                queue.fence("outbound stamp identity or outcome requires recovery: close and reopen before writing or syncing");
            }
            let _ = send.send(result);
            if unknown {
                queue.closed().await;
            }
            fence.disarm();
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: error.to_string(),
        })?
    }
    pub(crate) async fn retire_applied<T: PendingPayload>(
        &self,
        tracker: &StreamSeqTracker<S>,
        kind: EngineKind,
        expected: T,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let lease = self.enter().await?;
        let queue = self.clone();
        let tracker = tracker.clone();
        let key = expected.batch_id().to_be_bytes().to_vec();
        let payload = expected.encode()?;
        let stream = stream_id_for(kind, expected.collection());
        let seq = expected.seq();
        if seq == 0 || applied_seq < seq {
            return Err(LiteError::Sync {
                detail: format!(
                    "ACK frontier {applied_seq} does not consume pending sequence {seq}: retain the entry and reconnect"
                ),
            });
        }
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _lease = lease;
            let mut fence = MutationFence::new(queue.clone());
            let result = tracker
                .retire_pending(
                    stream,
                    applied_seq,
                    queue.namespace,
                    key.clone(),
                    payload.clone(),
                    seq,
                )
                .await;
            let unknown = matches!(&result, Err(LiteError::JoinError { .. }))
                || (result.is_err() && tracker.check_stream(stream).await.is_err());
            let changed = if matches!(
                &result,
                Err(LiteError::Corrupted { .. } | LiteError::Sync { .. })
            ) && !unknown
            {
                match queue.storage.get(queue.namespace, &key).await {
                    Ok(Some(actual)) => actual != payload,
                    _ => true,
                }
            } else {
                false
            };
            let result = match result {
                Ok(PendingRetirement::Removed) => queue.removed(),
                Ok(PendingRetirement::AlreadyAbsent) => Ok(()),
                Err(error) => {
                    if unknown || changed {
                        queue.fence(format!("outbound retirement identity or outcome requires recovery after {error}: close and reopen before writing or syncing"));
                    }
                    Err(error)
                }
            };
            let _ = send.send(result);
            if unknown {
                queue.closed().await;
            }
            fence.disarm();
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: error.to_string(),
        })?
    }
    pub(crate) async fn retire_terminal<T: PendingPayload>(
        &self,
        expected: T,
    ) -> Result<(), LiteError> {
        let lease = self.enter().await?;
        let queue = self.clone();
        let key = expected.batch_id().to_be_bytes().to_vec();
        let payload = expected.encode()?;
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let _lease = lease;
            let mut fence = MutationFence::new(queue.clone());
            let mut unknown = false;
            let result = async {
                let actual = queue.storage.get(queue.namespace, &key).await?;
                if actual.is_none() { return Ok(()); }
                if actual.as_ref() != Some(&payload) { queue.fence("terminal ACK contradicts durable payload: close and reopen"); return Err(invalid("terminal ACK contradicts durable payload")); }
                let writes = [WriteOp::Delete { ns: queue.namespace, key: key.clone() }];
                match queue.storage.batch_write(&writes).await {
                    Ok(()) => queue.removed(),
                    Err(error) => match queue.storage.get(queue.namespace, &key).await {
                        Ok(None) => queue.removed(),
                        Ok(Some(actual)) if actual == payload => Err(error),
                        actual => { unknown = true; queue.fence(format!("terminal retirement outcome unresolved after {error}: {actual:?}: close and reopen")); Err(LiteError::Storage { detail: "terminal retirement outcome unresolved: close and reopen before writing or syncing".into() }) }
                    }
                }
            }.await;
            let _ = send.send(result);
            if unknown {
                queue.closed().await;
            }
            fence.disarm();
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: error.to_string(),
        })?
    }
    fn removed(&self) -> Result<(), LiteError> {
        let mut state = self.shared.state.lock_or_recover();
        let Some(count) = state.count.checked_sub(1) else {
            state.fence = Some("outbound count contradicts retirement: close and reopen".into());
            return Err(invalid("outbound count contradicts retirement"));
        };
        state.count = count;
        Ok(())
    }
}

pub(super) struct MutationFence<S: StorageEngine> {
    queue: DurableOutboundQueue<S>,
    armed: bool,
}
impl<S: StorageEngine> MutationFence<S> {
    pub(super) fn new(queue: DurableOutboundQueue<S>) -> Self {
        Self { queue, armed: true }
    }
    pub(super) fn disarm(&mut self) {
        self.armed = false;
    }
}
impl<S: StorageEngine> Drop for MutationFence<S> {
    fn drop(&mut self) {
        if self.armed {
            self.queue.fence("outbound mutation task ended before resolving its outcome: close and reopen before writing or syncing");
        }
    }
}
