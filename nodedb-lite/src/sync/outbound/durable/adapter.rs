//! Typed payload codecs and batch-correlated in-flight ownership.

use super::{codec::PendingPayload, prepared::PreparedQueueBatch, state::DurableOutboundQueue};
use crate::{
    error::LiteError,
    storage::engine::StorageEngine,
    sync::stream_seq::{PendingStamp, StreamSeqTracker},
};
use nodedb_types::{Namespace, sync::wire::EngineKind};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::Mutex;

pub(crate) struct PayloadQueue<S: StorageEngine, T: PendingPayload> {
    pub queue: DurableOutboundQueue<S>,
    in_flight: Arc<Mutex<HashMap<u64, T>>>,
}
impl<S: StorageEngine, T: PendingPayload> PayloadQueue<S, T> {
    pub fn is_full(&self) -> bool {
        self.queue.is_full()
    }

    pub async fn open(
        storage: Arc<S>,
        namespace: Namespace,
        cap: usize,
    ) -> Result<Self, LiteError> {
        Ok(Self {
            queue: DurableOutboundQueue::open_with_cap(storage, namespace, cap).await?,
            in_flight: Arc::new(Mutex::new(HashMap::new())),
        })
    }
    pub async fn prepare<F>(
        &self,
        count: usize,
        encode: F,
    ) -> Result<PreparedQueueBatch<S>, LiteError>
    where
        F: FnOnce(&[u64]) -> Result<Vec<Vec<u8>>, LiteError>,
    {
        self.queue.prepare(count, encode).await
    }
    pub async fn drain(&self, limit: usize) -> Result<Vec<(Vec<u8>, T)>, LiteError> {
        let entries = self.queue.drain(limit).await?;
        let in_flight = self.in_flight.lock().await;
        entries
            .into_iter()
            .filter(|entry| !in_flight.contains_key(&entry.batch_id))
            .map(|entry| Ok((entry.key, T::decode(&entry.payload)?)))
            .collect()
    }
    pub async fn mark_in_flight(&self, batch: &T) -> Result<(), LiteError> {
        let _lease = self.queue.enter().await?;
        if batch.seq() == 0 {
            return Err(protocol("cannot send an unstamped outbound entry"));
        }
        let key = batch.batch_id().to_be_bytes();
        let actual = self.queue.storage.get(self.queue.namespace, &key).await?;
        let encoded = batch.encode()?;
        if actual.as_ref() != Some(&encoded) {
            return Err(protocol(
                "outbound correlation contradicts its durable payload",
            ));
        }
        let mut flights = self.in_flight.lock().await;
        if let Some(prior) = flights.get(&batch.batch_id())
            && prior.encode()? != encoded
        {
            return Err(protocol("outbound correlation changed while awaiting ACK"));
        }
        flights.insert(batch.batch_id(), batch.clone());
        Ok(())
    }
    pub async fn stamp(
        &self,
        tracker: &StreamSeqTracker<S>,
        kind: EngineKind,
        key: &[u8],
        batch: &T,
    ) -> Result<PendingStamp, LiteError> {
        self.queue.stamp(tracker, kind, key, batch).await
    }
    pub async fn retire_applied(
        &self,
        tracker: &StreamSeqTracker<S>,
        kind: EngineKind,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let Some(batch) = self.correlated(batch_id, collection).await? else {
            return Ok(());
        };
        self.queue
            .retire_applied(tracker, kind, batch, applied_seq)
            .await?;
        self.in_flight.lock().await.remove(&batch_id);
        Ok(())
    }
    pub async fn retire_applied_ack(
        &self,
        tracker: &StreamSeqTracker<S>,
        kind: EngineKind,
        batch_id: u64,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let Some(batch) = self.correlated(batch_id, collection).await? else {
            return Ok(());
        };
        if batch.seq() == 0 || batch.seq() > applied_seq {
            return Err(protocol(
                "outbound ACK frontier does not consume its correlated batch",
            ));
        }
        self.retire_applied_through(tracker, kind, collection, applied_seq)
            .await
    }
    pub async fn retire_applied_through(
        &self,
        tracker: &StreamSeqTracker<S>,
        kind: EngineKind,
        collection: &str,
        applied_seq: u64,
    ) -> Result<(), LiteError> {
        let mut batches: Vec<_> = self
            .in_flight
            .lock()
            .await
            .values()
            .filter(|batch| batch.collection() == collection && batch.seq() <= applied_seq)
            .map(|batch| (batch.seq(), batch.batch_id()))
            .collect();
        batches.sort_unstable();
        for (_, id) in batches {
            self.retire_applied(tracker, kind, id, collection, applied_seq)
                .await?;
        }
        Ok(())
    }
    async fn correlated(&self, id: u64, collection: &str) -> Result<Option<T>, LiteError> {
        let batch = self.in_flight.lock().await.get(&id).cloned();
        if batch
            .as_ref()
            .is_some_and(|batch| batch.collection() != collection)
        {
            return Err(protocol("outbound ACK collection contradicts its batch ID"));
        }
        Ok(batch)
    }
    pub async fn clear_in_flight(&self) {
        self.in_flight.lock().await.clear();
    }
    /// Retire every queued entry of `collection` and its in-flight records.
    /// Returns the number retired.
    pub async fn discard_collection(&self, collection: &str) -> Result<usize, LiteError> {
        let retired = self.queue.discard_collection::<T>(collection).await?;
        let mut in_flight = self.in_flight.lock().await;
        for batch_id in &retired {
            in_flight.remove(batch_id);
        }
        Ok(retired.len())
    }
}
fn protocol(detail: impl Into<String>) -> LiteError {
    LiteError::Sync {
        detail: detail.into(),
    }
}
