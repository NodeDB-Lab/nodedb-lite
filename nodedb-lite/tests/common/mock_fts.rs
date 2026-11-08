//! Ordered fts state for recording transport delegates.

use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

use nodedb_lite::LiteError;
use nodedb_lite::sync::outbound::fts::PendingFtsOperation;
use nodedb_types::Namespace;
use nodedb_types::sync::wire::{EngineKind, stream_id_for};

#[derive(Default)]
pub struct MockFtsState {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    pending: Vec<PendingFtsOperation>,
    in_flight: HashSet<u64>,
    assigned: HashMap<u64, u64>,
    retired: Vec<u64>,
}

impl MockFtsState {
    pub fn enqueue(&self, operations: Vec<PendingFtsOperation>) {
        let mut state = self.state.lock().expect("fts state lock");
        state.pending.extend(operations);
        state.pending.sort_by_key(PendingFtsOperation::batch_id);
    }

    pub fn pending(&self, limit: usize) -> Vec<PendingFtsOperation> {
        let state = self.state.lock().expect("fts state lock");
        state
            .pending
            .iter()
            .take(limit)
            .filter(|operation| !state.in_flight.contains(&operation.batch_id()))
            .cloned()
            .collect()
    }

    pub fn stamp(&self, operation: &mut PendingFtsOperation) -> Result<bool, LiteError> {
        let mut state = self.state.lock().expect("fts state lock");
        let Some(index) = state.pending.iter().position(|pending| {
            pending.namespace() == operation.namespace()
                && pending.durable_key() == operation.durable_key()
        }) else {
            return Ok(false);
        };
        let existing = &state.pending[index];
        if existing.encode_with_seq(0)? != operation.encode_with_seq(0)? {
            return Err(error("fts operation changed before stamping"));
        }
        let seq = if existing.seq() == 0 {
            let stream_id = stream_id_for(EngineKind::Fts, operation.collection());
            let last = state.assigned.entry(stream_id).or_default();
            *last = last
                .checked_add(1)
                .ok_or_else(|| error("fts sequence exhausted"))?;
            *last
        } else {
            existing.seq()
        };
        state.pending[index].set_seq(seq);
        operation.set_seq(seq);
        Ok(true)
    }

    pub fn mark(&self, operation: &PendingFtsOperation) -> Result<(), LiteError> {
        if operation.seq() == 0 {
            return Err(error("unstamped fts operation"));
        }
        self.state
            .lock()
            .expect("fts state lock")
            .in_flight
            .insert(operation.batch_id());
        Ok(())
    }

    pub fn retire(
        &self,
        namespace: Namespace,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let mut state = self.state.lock().expect("fts state lock");
        if !state.in_flight.contains(&batch_id) {
            return Ok(());
        }
        let Some(index) = state.pending.iter().position(|operation| {
            operation.namespace() == namespace && operation.batch_id() == batch_id
        }) else {
            return Ok(());
        };
        let operation = &state.pending[index];
        let stream_id = stream_id_for(EngineKind::Fts, operation.collection());
        let assigned = state.assigned.get(&stream_id).copied().unwrap_or(0);
        if applied_seq > assigned
            || operation.collection() != collection
            || operation.seq() == 0
            || applied_seq < operation.seq()
        {
            return Err(error("fts ACK does not consume its pending operation"));
        }
        state.pending.remove(index);
        state.in_flight.remove(&batch_id);
        state.retired.push(batch_id);
        Ok(())
    }

    pub fn retired(&self) -> Vec<u64> {
        self.state.lock().expect("fts state lock").retired.clone()
    }

    pub fn clear_in_flight(&self) {
        self.state.lock().expect("fts state lock").in_flight.clear();
    }
}

fn error(detail: &str) -> LiteError {
    LiteError::Sync {
        detail: detail.to_owned(),
    }
}
