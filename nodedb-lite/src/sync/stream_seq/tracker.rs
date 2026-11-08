// SPDX-License-Identifier: Apache-2.0

//! Cancellation-owned frontier admission and publication.

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use nodedb_types::Namespace;
use tokio::sync::{Mutex, OwnedRwLockReadGuard, RwLock};

use super::{
    codec::{self, Frontier},
    durability::{self, Change},
};
use crate::{error::LiteError, storage::engine::StorageEngine};

pub(super) struct Inner<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) state: Mutex<HashMap<u64, StreamState>>,
    admission: Arc<RwLock<()>>,
    sealed: AtomicBool,
}

#[derive(Default)]
pub(super) struct StreamState {
    pub(super) frontier: Option<Frontier>,
    pub(super) fence: Option<String>,
}

impl StreamState {
    pub(super) fn checked(&self) -> Result<Frontier, LiteError> {
        if let Some(detail) = &self.fence {
            return Err(LiteError::Storage {
                detail: detail.clone(),
            });
        }
        Ok(self.frontier.unwrap_or_default())
    }
}

/// Serializes durable sequence assignment, pending stamps, and acknowledgements.
pub struct StreamSeqTracker<S: StorageEngine> {
    pub(super) inner: Arc<Inner<S>>,
}

impl<S: StorageEngine> Clone for StreamSeqTracker<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// Read one checked frontier without publishing tracker state or writing storage.
pub(crate) async fn persisted_last_assigned<S: StorageEngine>(
    storage: &S,
    stream_id: u64,
) -> Result<u64, LiteError> {
    let key = codec::key(stream_id);
    let Some(value) = storage.get(Namespace::Meta, &key).await? else {
        return Ok(0);
    };
    let (_, frontier) = codec::decode(&key, &value)?;
    Ok(frontier.last_assigned)
}

impl<S: StorageEngine> StreamSeqTracker<S> {
    pub async fn load(storage: Arc<S>) -> Result<Self, LiteError> {
        let state = codec::load(&*storage)
            .await?
            .into_iter()
            .map(|(id, frontier)| {
                (
                    id,
                    StreamState {
                        frontier: Some(frontier),
                        fence: None,
                    },
                )
            })
            .collect();
        Ok(Self {
            inner: Arc::new(Inner {
                storage,
                state: Mutex::new(state),
                admission: Arc::new(RwLock::new(())),
                sealed: AtomicBool::new(false),
            }),
        })
    }

    /// Prevent new sequence and pending-entry mutations during database closure.
    pub(crate) fn seal(&self) {
        self.inner.sealed.store(true, Ordering::Release);
    }

    /// Wait for every handed-off mutation without cancelling its storage write.
    pub(crate) async fn seal_and_drain(&self) {
        self.seal();
        let _drained = self.inner.admission.write().await;
    }

    /// Check a stream fence without creating or changing its frontier.
    pub(crate) async fn check_stream(&self, stream_id: u64) -> Result<(), LiteError> {
        let states = self.inner.state.lock().await;
        match states.get(&stream_id) {
            Some(state) => state.checked().map(|_| ()),
            None => Ok(()),
        }
    }

    /// Persist an unbound sequence for callers without a pending payload.
    pub async fn next_seq(&self, stream_id: u64) -> Result<u64, LiteError> {
        let admission = self.inner.enter().await?;
        let inner = Arc::clone(&self.inner);
        owned(async move {
            let _admission = admission;
            let mut states = inner.state.lock().await;
            let state = states.entry(stream_id).or_default();
            let mut next = state.checked()?;
            next.last_assigned = next
                .last_assigned
                .checked_add(1)
                .ok_or_else(|| exhausted(stream_id))?;
            let change = frontier_change(stream_id, state.frontier, next);
            durability::persist(&*inner.storage, stream_id, state, next, &[change]).await?;
            Ok(next.last_assigned)
        })
        .await
    }

    /// Persist the acknowledged frontier without racing pending-entry stamping.
    pub async fn record_ack(&self, stream_id: u64, applied_seq: u64) -> Result<(), LiteError> {
        let admission = self.inner.enter().await?;
        let inner = Arc::clone(&self.inner);
        owned(async move {
            let _admission = admission;
            let mut states = inner.state.lock().await;
            let state = states.entry(stream_id).or_default();
            let mut next = state.checked()?;
            if applied_seq <= next.last_acked {
                return Ok(());
            }
            next.last_acked = applied_seq;
            next.last_assigned = next.last_assigned.max(applied_seq);
            let change = frontier_change(stream_id, state.frontier, next);
            durability::persist(&*inner.storage, stream_id, state, next, &[change]).await
        })
        .await
    }

    pub async fn last_acked(&self, stream_id: u64) -> u64 {
        self.inner
            .state
            .lock()
            .await
            .get(&stream_id)
            .and_then(|state| state.frontier)
            .map_or(0, |frontier| frontier.last_acked)
    }

    pub async fn last_assigned(&self, stream_id: u64) -> u64 {
        self.inner
            .state
            .lock()
            .await
            .get(&stream_id)
            .and_then(|state| state.frontier)
            .map_or(0, |frontier| frontier.last_assigned)
    }
}

impl<S: StorageEngine> Inner<S> {
    pub(super) async fn enter(&self) -> Result<OwnedRwLockReadGuard<()>, LiteError> {
        let closed = || LiteError::Storage {
            detail: "stream sequence tracker is closing: reopen the database before sending".into(),
        };
        if self.sealed.load(Ordering::Acquire) {
            return Err(closed());
        }
        let admission = Arc::clone(&self.admission).read_owned().await;
        if self.sealed.load(Ordering::Acquire) {
            return Err(closed());
        }
        Ok(admission)
    }
}

pub(super) fn frontier_change(stream_id: u64, prior: Option<Frontier>, next: Frontier) -> Change {
    Change {
        namespace: Namespace::Meta,
        key: codec::key(stream_id),
        prior: prior.map(codec::encode),
        next: Some(codec::encode(next)),
    }
}

pub(super) fn exhausted(stream_id: u64) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "stream {stream_id:016x} sequence counter is exhausted: create a new producer identity before sending"
        ),
    }
}

#[cfg(not(target_arch = "wasm32"))]
pub(super) async fn owned<T, F>(operation: F) -> Result<T, LiteError>
where
    T: Send + 'static,
    F: Future<Output = Result<T, LiteError>> + Send + 'static,
{
    let (send, receive) = tokio::sync::oneshot::channel();
    crate::runtime::spawn(async move {
        let _ = send.send(operation.await);
    });
    receive.await.map_err(|error| LiteError::JoinError {
        detail: error.to_string(),
    })?
}

#[cfg(target_arch = "wasm32")]
pub(super) async fn owned<T, F>(operation: F) -> Result<T, LiteError>
where
    T: 'static,
    F: Future<Output = Result<T, LiteError>> + 'static,
{
    let (send, receive) = tokio::sync::oneshot::channel();
    crate::runtime::spawn(async move {
        let _ = send.send(operation.await);
    });
    receive.await.map_err(|error| LiteError::JoinError {
        detail: error.to_string(),
    })?
}
