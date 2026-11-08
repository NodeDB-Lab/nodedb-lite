// SPDX-License-Identifier: Apache-2.0

//! Bounded recovery checks both pending kinds before accepting writes.

use std::collections::{HashMap, VecDeque};

use nodedb_types::{
    Namespace,
    sync::wire::{EngineKind, stream_id_for},
};

use super::{PendingFtsOperation, state::Admission, types::invalid};
use crate::{
    error::LiteError,
    storage::engine::{KvPair, StorageEngine},
};

pub(super) const HIGH_WATER_KEY: &[u8] = b"sync.fts_batch_id";
const PAGE_SIZE: usize = 256;

struct Cursor {
    namespace: Namespace,
    page: VecDeque<KvPair>,
    start: Vec<u8>,
    last_key: u64,
    last_batch: u64,
    count: u64,
    done: bool,
}

impl Cursor {
    fn new(namespace: Namespace) -> Self {
        Self {
            namespace,
            page: VecDeque::new(),
            start: Vec::new(),
            last_key: 0,
            last_batch: 0,
            count: 0,
            done: false,
        }
    }

    async fn next<S: StorageEngine>(
        &mut self,
        storage: &S,
    ) -> Result<Option<PendingFtsOperation>, LiteError> {
        if self.page.is_empty() && !self.done {
            let page = storage
                .scan_range(self.namespace, &self.start, PAGE_SIZE)
                .await?;
            self.done = page.len() < PAGE_SIZE;
            if let Some((key, _)) = page.last() {
                self.start.clone_from(key);
                self.start.push(0);
            }
            self.page = page.into();
        }
        let Some((key, payload)) = self.page.pop_front() else {
            return Ok(None);
        };
        let key_id = decode_counter(&key, "pending key has invalid length")?;
        let operation = PendingFtsOperation::decode(self.namespace, key, &payload)?;
        if key_id == 0 || key_id <= self.last_key {
            return Err(invalid(
                "pending keys are not strictly increasing nonzero IDs",
            ));
        }
        if operation.batch_id() <= self.last_batch {
            return Err(invalid("batch order contradicts durable key order"));
        }
        self.count = self
            .count
            .checked_add(1)
            .ok_or_else(|| invalid("pending count exceeds u64"))?;
        self.last_key = key_id;
        self.last_batch = operation.batch_id();
        Ok(Some(operation))
    }
}

pub(super) async fn recover<S: StorageEngine>(storage: &S) -> Result<Admission, LiteError> {
    let high_water = storage.get(Namespace::Meta, HIGH_WATER_KEY).await?;
    let stored_max = high_water
        .as_deref()
        .map(|value| decode_counter(value, "batch high-water has invalid length"))
        .transpose()?;
    if stored_max == Some(0) {
        return Err(invalid("batch high-water is zero"));
    }
    let mut inserts = Cursor::new(Namespace::FtsIndexPending);
    let mut deletes = Cursor::new(Namespace::FtsDeletePending);
    let mut insert = inserts.next(storage).await?;
    let mut delete = deletes.next(storage).await?;
    let mut max_batch = 0;
    let mut stream_order: HashMap<String, (u64, bool)> = HashMap::new();
    while insert.is_some() || delete.is_some() {
        let take_insert = match (&insert, &delete) {
            (Some(a), Some(b)) => {
                if a.batch_id() == b.batch_id() {
                    return Err(invalid("duplicate batch ID across pending kinds"));
                }
                a.batch_id() < b.batch_id()
            }
            (Some(_), None) => true,
            _ => false,
        };
        let operation = if take_insert {
            let current = insert.take();
            insert = inserts.next(storage).await?;
            current
        } else {
            let current = delete.take();
            delete = deletes.next(storage).await?;
            current
        };
        if let Some(operation) = operation {
            max_batch = operation.batch_id();
            let order = stream_order
                .entry(operation.collection().to_owned())
                .or_default();
            if operation.seq() == 0 {
                order.1 = true;
            } else {
                if order.1 || operation.seq() <= order.0 {
                    return Err(invalid("persisted stream sequence contradicts batch order"));
                }
                order.0 = operation.seq();
            }
        }
    }
    if stored_max.is_some_and(|highest| highest < max_batch) {
        return Err(invalid("batch high-water trails pending batch IDs"));
    }
    for (collection, (max_seq, _)) in stream_order {
        if max_seq == 0 {
            continue;
        }
        let stream_id = stream_id_for(EngineKind::Fts, &collection);
        let assigned = crate::sync::stream_seq::persisted_last_assigned(storage, stream_id).await?;
        if max_seq > assigned {
            return Err(invalid(&format!(
                "pending sequence {max_seq} for collection {collection:?} exceeds durable stream {stream_id:016x} frontier {assigned}"
            )));
        }
    }
    let highest = stored_max.unwrap_or(max_batch);
    Ok(Admission {
        next_batch: advance(highest)?,
        next_insert: advance(inserts.last_key)?,
        next_delete: advance(deletes.last_key)?,
        high_water,
        durable: [inserts.count, deletes.count],
        volatile: [0, 0],
        dirty: [false, false],
        staged: Default::default(),
        private: Default::default(),
        cap: usize::MAX,
        sealed: false,
        in_flight: Default::default(),

        fence: None,
    })
}

fn decode_counter(bytes: &[u8], detail: &str) -> Result<u64, LiteError> {
    let value = <[u8; 8]>::try_from(bytes).map_err(|_| invalid(detail))?;
    Ok(u64::from_be_bytes(value))
}

pub(super) fn advance(value: u64) -> Result<u64, LiteError> {
    value.checked_add(1).ok_or_else(|| LiteError::Backpressure { detail: "FTS outbound counter exhausted; acknowledge pending entries and reopen with a valid counter backup".into() })
}
