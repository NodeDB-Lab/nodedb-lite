// SPDX-License-Identifier: Apache-2.0

//! Atomic sequence stamps and terminal pending-entry retirement.

use std::sync::Arc;

use nodedb_types::Namespace;

use super::{
    StreamSeqTracker,
    durability::{self, Change},
    tracker::{exhausted, frontier_change, owned},
};
use crate::{error::LiteError, storage::engine::StorageEngine};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingStamp {
    Ready(u64),
    Retired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PendingRetirement {
    Removed,
    AlreadyAbsent,
}

impl<S: StorageEngine> StreamSeqTracker<S> {
    /// Stamp the actual durable entry while checking its immutable identity.
    pub(crate) async fn stamp_pending<F, D>(
        &self,
        stream_id: u64,
        namespace: Namespace,
        key: Vec<u8>,
        encode_with_seq: F,
        decode_seq: D,
    ) -> Result<PendingStamp, LiteError>
    where
        F: Fn(u64) -> Result<Vec<u8>, LiteError> + Send + 'static,
        D: Fn(&[u8]) -> Result<u64, LiteError> + Send + 'static,
    {
        check_namespace(namespace)?;
        let admission = self.inner.enter().await?;
        let inner = Arc::clone(&self.inner);
        owned(async move {
            let _admission = admission;
            let mut states = inner.state.lock().await;
            let state = states.entry(stream_id).or_default();
            let frontier = state.checked()?;
            let Some(actual) = inner.storage.get(namespace, &key).await? else {
                return Ok(PendingStamp::Retired);
            };
            let actual_seq = decode_seq(&actual)?;
            if actual != encode_with_seq(actual_seq)? {
                return Err(identity_changed(stream_id, &key));
            }
            if actual_seq != 0 {
                if actual_seq > frontier.last_assigned {
                    return Err(LiteError::Corrupted {
                        detail: format!("pending entry {key:02X?} sequence {actual_seq} exceeds stream {stream_id:016x} frontier {}: restore a valid backup", frontier.last_assigned),
                    });
                }
                return Ok(PendingStamp::Ready(actual_seq));
            }
            let mut next = frontier;
            next.last_assigned = frontier.last_assigned.checked_add(1).ok_or_else(|| exhausted(stream_id))?;
            let payload = encode_with_seq(next.last_assigned)?;
            let changes = [
                frontier_change(stream_id, state.frontier, next),
                Change { namespace, key, prior: Some(actual), next: Some(payload) },
            ];
            durability::persist(&*inner.storage, stream_id, state, next, &changes).await?;
            Ok(PendingStamp::Ready(next.last_assigned))
        }).await
    }

    /// Retire only the exact entry covered by a terminal stream acknowledgement.
    pub(crate) async fn retire_pending(
        &self,
        stream_id: u64,
        applied_seq: u64,
        namespace: Namespace,
        key: Vec<u8>,
        expected_payload: Vec<u8>,
        entry_seq: u64,
    ) -> Result<PendingRetirement, LiteError> {
        check_namespace(namespace)?;
        if entry_seq == 0 || applied_seq < entry_seq {
            return Err(LiteError::Sync {
                detail: format!(
                    "ACK frontier {applied_seq} does not consume pending sequence {entry_seq} on stream {stream_id:016x}: retain the entry and reconnect"
                ),
            });
        }
        let admission = self.inner.enter().await?;
        let inner = Arc::clone(&self.inner);
        owned(async move {
            let _admission = admission;
            let mut states = inner.state.lock().await;
            let state = states.entry(stream_id).or_default();
            let mut next = state.checked()?;
            if applied_seq > next.last_assigned {
                return Err(LiteError::Sync {
                    detail: format!("ACK frontier {applied_seq} exceeds assigned frontier {} on stream {stream_id:016x}: retain pending entries and reconnect", next.last_assigned),
                });
            }
            let actual = inner.storage.get(namespace, &key).await?;
            let Some(actual) = actual else {
                if next.last_acked >= entry_seq {
                    return Ok(PendingRetirement::AlreadyAbsent);
                }
                return Err(identity_changed(stream_id, &key));
            };
            if actual != expected_payload {
                return Err(identity_changed(stream_id, &key));
            }
            next.last_acked = next.last_acked.max(applied_seq);
            let changes = [
                frontier_change(stream_id, state.frontier, next),
                Change { namespace, key, prior: Some(actual), next: None },
            ];
            durability::persist(&*inner.storage, stream_id, state, next, &changes).await?;
            Ok(PendingRetirement::Removed)
        }).await
    }
}

fn check_namespace(namespace: Namespace) -> Result<(), LiteError> {
    if namespace == Namespace::Meta {
        return Err(LiteError::BadRequest {
            detail: "pending-entry mutation cannot target Meta: use its engine pending namespace"
                .into(),
        });
    }
    Ok(())
}

fn identity_changed(stream_id: u64, key: &[u8]) -> LiteError {
    LiteError::Sync {
        detail: format!(
            "pending entry {key:02X?} changed on stream {stream_id:016x}: reload the durable queue before sending"
        ),
    }
}
