// SPDX-License-Identifier: Apache-2.0

//! Queue IO ownership spans durable ACK retirement and memory publication.

use super::{
    FtsOutbound, PendingFtsOperation,
    state::{Shared, index},
    types::invalid,
};
use crate::{
    error::LiteError,
    nodedb::lock_ext::LockExt,
    storage::engine::StorageEngine,
    sync::stream_seq::{PendingRetirement, StreamSeqTracker},
};
use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};
use std::sync::Arc;

struct IoFence {
    shared: Arc<Shared>,
    armed: bool,
}
impl Drop for IoFence {
    fn drop(&mut self) {
        if self.armed {
            self.shared.state.lock_or_recover().fence = Some("FTS ACK IO stopped before its outcome resolved; close and reopen before writing or syncing text".into());
        }
    }
}
impl<S: StorageEngine> FtsOutbound<S> {
    pub(crate) async fn retire_ack(
        &self,
        tracker: &StreamSeqTracker<S>,
        namespace: Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let _lease = self.shared.io.lock().await;
        self.shared.state.lock_or_recover().check()?;
        let kind = index(namespace)?;
        let key = {
            let state = self.shared.state.lock_or_recover();
            match state.in_flight.get(&batch_id) {
                Some((ns, key)) if *ns == namespace => key.clone(),
                Some(_) => return Err(invalid("ACK namespace contradicts its in-flight entry")),
                None => return Ok(()),
            }
        };
        let mut fence = IoFence {
            shared: Arc::clone(&self.shared),
            armed: true,
        };
        let outcome = async {
            self.refresh_dirty().await?;
            let Some(payload) = self.storage.get(namespace, &key).await? else {
                self.shared.state.lock_or_recover().dirty[kind] = true;
                return Ok(());
            };
            let operation = PendingFtsOperation::decode(namespace, key.clone(), &payload)?;
            if operation.collection() != collection || operation.batch_id() != batch_id {
                return Err(LiteError::Sync {
                    detail: "FTS ACK does not match its pending operation".into(),
                });
            }
            let seq = operation.seq();
            if seq == 0 || applied_seq < seq {
                return Err(LiteError::Sync {
                    detail: format!(
                        "FTS ACK frontier {applied_seq} does not consume pending sequence {seq}"
                    ),
                });
            }
            let next_count = self.shared.state.lock_or_recover().durable[kind]
                .checked_sub(1)
                .ok_or_else(|| invalid("pending count contradicts durable ACK record"))?;
            let expected = operation.encode_with_seq(seq)?;
            self.shared.state.lock_or_recover().dirty[kind] = true;
            let retired = tracker
                .retire_pending(
                    stream_id_for(EngineKind::Fts, collection),
                    applied_seq,
                    namespace,
                    key.clone(),
                    expected,
                    seq,
                )
                .await?;
            let mut state = self.shared.state.lock_or_recover();
            if retired == PendingRetirement::Removed {
                state.durable[kind] = next_count;
                state.dirty[kind] = false;
                self.shared.sync_full(&state);
            }
            if state
                .in_flight
                .get(&batch_id)
                .is_some_and(|(ns, stored)| *ns == namespace && *stored == key)
            {
                state.in_flight.remove(&batch_id);
            }
            Ok(())
        }
        .await;
        if !matches!(outcome, Err(LiteError::JoinError { .. })) {
            fence.armed = false;
            if outcome.is_err() {
                self.shared.state.lock_or_recover().dirty[kind] = true;
            }
        }
        outcome
    }
}
