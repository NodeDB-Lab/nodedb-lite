//! Shared queue lifecycle, cached counts, and strict bounded recovery.

use super::codec::{self, invalid};
use crate::{error::LiteError, nodedb::LockExt, storage::engine::StorageEngine};
use nodedb_types::Namespace;
use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex},
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedMutexGuard};

#[derive(Debug, Clone)]
pub struct DurableEntry {
    pub key: Vec<u8>,
    pub batch_id: u64,
    pub collection: String,
    pub seq: u64,
    pub payload: Vec<u8>,
}
pub(super) struct State {
    pub count: u64,
    pub high_water: u64,
    pub sealed: bool,
    pub fence: Option<String>,
}
impl State {
    pub fn check(&self) -> Result<(), LiteError> {
        if let Some(detail) = &self.fence {
            return Err(LiteError::Storage {
                detail: detail.clone(),
            });
        }
        if self.sealed {
            return Err(LiteError::Storage {
                detail: "outbound queue is closed: reopen before writing or syncing".into(),
            });
        }
        Ok(())
    }
}
pub(super) struct Shared {
    pub io: Arc<AsyncMutex<()>>,
    pub state: Mutex<State>,
    pub closed: Notify,
}
pub struct DurableOutboundQueue<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) namespace: Namespace,
    pub(super) cap: usize,
    pub(super) shared: Arc<Shared>,
}
impl<S: StorageEngine> Clone for DurableOutboundQueue<S> {
    fn clone(&self) -> Self {
        Self {
            storage: Arc::clone(&self.storage),
            namespace: self.namespace,
            cap: self.cap,
            shared: Arc::clone(&self.shared),
        }
    }
}
impl<S: StorageEngine> DurableOutboundQueue<S> {
    pub const DEFAULT_CAP: usize = 100_000;
    pub async fn open(storage: Arc<S>, namespace: Namespace) -> Result<Self, LiteError> {
        Self::open_with_cap(storage, namespace, Self::DEFAULT_CAP).await
    }
    pub async fn open_with_cap(
        storage: Arc<S>,
        namespace: Namespace,
        cap: usize,
    ) -> Result<Self, LiteError> {
        let metadata_key = codec::high_water_key(namespace)?;
        let stored = storage.get(Namespace::Meta, &metadata_key).await?;
        let high_water = match stored {
            Some(value) => codec::key_id(&value)?,
            None => 0,
        };
        let mut count = 0u64;
        let mut maximum_seqs = HashMap::<String, u64>::new();
        let mut seen_seqs = HashSet::new();
        let mut cursor: Option<Vec<u8>> = None;
        let mut previous: Option<Vec<u8>> = None;
        loop {
            let keys = storage
                .scan_keys_range(namespace, cursor.as_deref(), None, 128)
                .await?;
            if keys.is_empty() {
                break;
            }
            for key in keys {
                if previous.as_ref().is_some_and(|prior| prior >= &key) {
                    return Err(invalid("outbound recovery keys are unordered"));
                }
                let payload = storage
                    .get(namespace, &key)
                    .await?
                    .ok_or_else(|| invalid("outbound recovery key has no payload"))?;
                let entry = codec::check(namespace, key, payload)?;
                if entry.batch_id > high_water {
                    return Err(invalid("outbound entry exceeds persisted high water"));
                }
                if entry.seq != 0 {
                    if !seen_seqs.insert((entry.collection.clone(), entry.seq)) {
                        return Err(invalid("outbound entries duplicate a collection sequence"));
                    }
                    let maximum = maximum_seqs.entry(entry.collection).or_default();
                    *maximum = (*maximum).max(entry.seq);
                }
                previous = Some(entry.key.clone());
                let mut after = entry.key;
                after.push(0);
                cursor = Some(after);
                count = count
                    .checked_add(1)
                    .ok_or_else(|| invalid("outbound count exceeds u64"))?;
                if count > cap as u64 {
                    return Err(invalid("outbound persisted count exceeds capacity"));
                }
            }
        }
        let kind = codec::engine_kind(namespace)?;
        for (collection, seq) in maximum_seqs {
            let stream = nodedb_types::sync::wire::stream_id_for(kind, &collection);
            let last = crate::sync::stream_seq::persisted_last_assigned(&*storage, stream).await?;
            if seq > last {
                return Err(invalid(
                    "outbound sequence exceeds its persisted stream frontier",
                ));
            }
        }
        Ok(Self {
            storage,
            namespace,
            cap,
            shared: Arc::new(Shared {
                io: Arc::new(AsyncMutex::new(())),
                state: Mutex::new(State {
                    count,
                    high_water,
                    sealed: false,
                    fence: None,
                }),
                closed: Notify::new(),
            }),
        })
    }
    pub(super) async fn enter(&self) -> Result<OwnedMutexGuard<()>, LiteError> {
        loop {
            let changed = self.shared.closed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            self.shared.state.lock_or_recover().check()?;
            tokio::select! {
                lease = Arc::clone(&self.shared.io).lock_owned() => {
                    self.shared.state.lock_or_recover().check()?;
                    return Ok(lease);
                }
                _ = changed => {}
            }
        }
    }
    pub async fn len(&self) -> Result<u64, LiteError> {
        let _lease = self.enter().await?;
        Ok(self.shared.state.lock_or_recover().count)
    }
    pub async fn is_empty(&self) -> Result<bool, LiteError> {
        Ok(self.len().await? == 0)
    }
    /// Whether the cached queue count has reached or exceeded capacity (non-blocking).
    pub fn is_full(&self) -> bool {
        self.shared.state.lock_or_recover().count >= self.cap as u64
    }
    pub async fn ensure_room(&self, count: usize) -> Result<(), LiteError> {
        let _lease = self.enter().await?;
        self.room(count)
    }
    pub(super) fn room(&self, count: usize) -> Result<(), LiteError> {
        let state = self.shared.state.lock_or_recover();
        if state
            .count
            .checked_add(count as u64)
            .is_none_or(|next| next > self.cap as u64)
        {
            return Err(LiteError::Backpressure {
                detail: format!(
                    "outbound queue holds {} entries with capacity {}: sync before adding {count} entries",
                    state.count, self.cap
                ),
            });
        }
        Ok(())
    }
    pub fn seal(&self) {
        self.shared.state.lock_or_recover().sealed = true;
        self.shared.closed.notify_waiters();
    }
    pub async fn seal_and_drain(&self) {
        self.seal();
        let _lease = self.shared.io.lock().await;
    }
    pub(super) async fn closed(&self) {
        loop {
            let changed = self.shared.closed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if self.shared.state.lock_or_recover().sealed {
                return;
            }
            changed.await;
        }
    }
    pub(super) fn fence(&self, detail: impl Into<String>) {
        self.shared.state.lock_or_recover().fence = Some(detail.into());
        self.shared.closed.notify_waiters();
    }
    pub async fn drain(&self, limit: usize) -> Result<Vec<DurableEntry>, LiteError> {
        let _lease = self.enter().await?;
        let limit = limit.min(self.cap);
        let keys = self
            .storage
            .scan_keys_range(self.namespace, None, None, limit)
            .await?;
        let mut entries = Vec::new();
        let mut bytes = 0usize;
        let mut previous: Option<Vec<u8>> = None;
        let high_water = self.shared.state.lock_or_recover().high_water;
        for key in keys {
            if previous.as_ref().is_some_and(|prior| prior >= &key) {
                return Err(self.corruption("outbound drain keys are unordered"));
            }
            let payload = self
                .storage
                .get(self.namespace, &key)
                .await?
                .ok_or_else(|| self.corruption("outbound drain key has no payload"))?;
            let next_bytes = bytes
                .saturating_add(key.len())
                .saturating_add(payload.len());
            if !entries.is_empty() && next_bytes > 8 * 1024 * 1024 {
                break;
            }
            let entry = match codec::check(self.namespace, key, payload) {
                Ok(entry) => entry,
                Err(error) => {
                    self.fence(error.to_string());
                    return Err(error);
                }
            };
            if entry.batch_id > high_water {
                return Err(self.corruption("outbound drain entry exceeds persisted high water"));
            }
            previous = Some(entry.key.clone());
            entries.push(entry);
            bytes = next_bytes;
            if bytes >= 8 * 1024 * 1024 {
                break;
            }
        }
        Ok(entries)
    }

    /// Every queued payload, sent or not, in queue order. Bounded by the
    /// queue's capacity.
    pub async fn payloads(&self) -> Result<Vec<Vec<u8>>, LiteError> {
        let _lease = self.enter().await?;
        Ok(self
            .entries_leased()
            .await?
            .into_iter()
            .map(|entry| entry.payload)
            .collect())
    }

    /// Every queued entry, sent or not, in queue order. Bounded by the
    /// queue's capacity. The caller holds this queue's IO lease.
    pub(super) async fn entries_leased(&self) -> Result<Vec<DurableEntry>, LiteError> {
        let keys = self
            .storage
            .scan_keys_range(self.namespace, None, None, self.cap)
            .await?;
        let mut entries = Vec::with_capacity(keys.len());
        for key in keys {
            let payload = self
                .storage
                .get(self.namespace, &key)
                .await?
                .ok_or_else(|| self.corruption("outbound key has no payload"))?;
            let entry = match codec::check(self.namespace, key, payload) {
                Ok(entry) => entry,
                Err(error) => {
                    self.fence(error.to_string());
                    return Err(error);
                }
            };
            entries.push(entry);
        }
        Ok(entries)
    }

    fn corruption(&self, detail: &str) -> LiteError {
        let error = invalid(detail);
        self.fence(error.to_string());
        error
    }
    pub async fn drain_batch(&self, limit: usize) -> Result<Vec<(Vec<u8>, Vec<u8>)>, LiteError> {
        Ok(self
            .drain(limit)
            .await?
            .into_iter()
            .map(|entry| (entry.key, entry.payload))
            .collect())
    }
}
