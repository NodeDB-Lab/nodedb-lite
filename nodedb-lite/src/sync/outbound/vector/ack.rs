// SPDX-License-Identifier: Apache-2.0

//! One queue admission owns ACK retirement and cached-count publication.

use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};

use super::{PendingVectorOperation, VectorOutbound, types::invalid};
use crate::{
    error::LiteError,
    storage::engine::StorageEngine,
    sync::stream_seq::{PendingRetirement, StreamSeqTracker},
};

impl<S: StorageEngine> VectorOutbound<S> {
    pub(crate) async fn retire_ack(
        &self,
        tracker: &StreamSeqTracker<S>,
        namespace: Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let mut admission = self.enter_admission().await?;
        admission.check()?;
        let Some(key) = self.in_flight_key(batch_id, namespace).await? else {
            return Ok(());
        };
        admission.fence = Some("vector ACK retirement stopped before its durable outcome resolved; close and reopen before syncing or writing vectors".into());
        let result = async {
            let Some(payload) = self.storage.get(namespace, &key).await? else {
                admission.count_mut(namespace)?.dirty = true;
                return Ok(());
            };
            let operation = PendingVectorOperation::decode(namespace, key.clone(), &payload)?;
            if operation.collection() != collection || operation.batch_id() != batch_id {
                return Err(protocol_error(
                    "vector ACK does not match its pending operation",
                ));
            }
            let seq = operation.seq();
            if seq == 0 || applied_seq < seq {
                return Err(protocol_error(format!(
                    "vector ACK frontier {applied_seq} does not consume pending sequence {seq}"
                )));
            }
            let current = self.current_count(&mut admission, namespace).await?;
            let Some(next_count) = current.checked_sub(1) else {
                admission.count_mut(namespace)?.dirty = true;
                return Err(invalid(
                    "cached pending count contradicts its durable ACK record",
                ));
            };
            let expected = operation.encode_with_seq(seq)?;
            admission.count_mut(namespace)?.dirty = true;
            let outcome = tracker
                .retire_pending(
                    stream_id_for(EngineKind::Vector, collection),
                    applied_seq,
                    namespace,
                    key.clone(),
                    expected,
                    seq,
                )
                .await?;
            if outcome == PendingRetirement::Removed {
                let count = admission.count_mut(namespace)?;
                count.value = next_count;
                count.dirty = false;
                admission.sync_full();
            }
            self.complete_in_flight(batch_id, namespace, &key).await
        }
        .await;
        if !matches!(result, Err(LiteError::JoinError { .. })) {
            if result.is_err() {
                admission.count_mut(namespace)?.dirty = true;
            }
            admission.fence = None;
        }
        result
    }
}

fn protocol_error(detail: impl Into<String>) -> LiteError {
    LiteError::Sync {
        detail: detail.into(),
    }
}
