// SPDX-License-Identifier: Apache-2.0

//! Short synchronous admission and independent durable IO ownership.

use super::{PendingFtsOperation, types::invalid};
use crate::{error::LiteError, nodedb::lock_ext::LockExt, storage::engine::StorageEngine};
use nodedb_types::Namespace;
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    sync::{Arc, Mutex},
};
use tokio::sync::{Mutex as AsyncMutex, Notify, OwnedRwLockReadGuard, RwLock};

pub(super) struct Admission {
    pub next_batch: u64,
    pub next_insert: u64,
    pub next_delete: u64,
    pub high_water: Option<Vec<u8>>,
    pub durable: [u64; 2],
    pub volatile: [u64; 2],
    pub dirty: [bool; 2],
    pub staged: VecDeque<PendingFtsOperation>,
    pub private: BTreeSet<u64>,
    pub in_flight: HashMap<u64, (Namespace, Vec<u8>)>,
    pub cap: usize,
    pub sealed: bool,
    pub fence: Option<String>,
}
impl Admission {
    pub fn is_saturated(&self) -> bool {
        self.durable[0].saturating_add(self.volatile[0]) >= self.cap as u64
            || self.durable[1].saturating_add(self.volatile[1]) >= self.cap as u64
    }

    pub fn check(&self) -> Result<(), LiteError> {
        if let Some(detail) = &self.fence {
            return Err(LiteError::Storage {
                detail: detail.clone(),
            });
        }
        if self.sealed {
            return Err(LiteError::Backpressure {
                detail: "FTS outbound is closing; reopen before writing text".into(),
            });
        }
        Ok(())
    }
    pub fn barrier(&self) -> Option<u64> {
        self.staged
            .front()
            .map(PendingFtsOperation::batch_id)
            .into_iter()
            .chain(self.private.iter().next().copied())
            .min()
    }
    pub fn room(&self, additional: [u64; 2]) -> Result<(), LiteError> {
        for (kind, extra) in additional.into_iter().enumerate() {
            let volatile = self.volatile[kind];
            let total = self.durable[kind]
                .checked_add(volatile)
                .and_then(|v| v.checked_add(extra))
                .ok_or_else(|| invalid("pending count exceeds u64"))?;
            if self.dirty[kind] {
                return Err(LiteError::Backpressure {
                    detail:
                        "FTS pending count needs refresh; drain outbound operations before retrying"
                            .into(),
                });
            }
            if total > self.cap as u64 {
                return Err(LiteError::Backpressure {
                    detail: format!(
                        "FTS outbound capacity {} reached; acknowledge pending operations before retrying",
                        self.cap
                    ),
                });
            }
        }
        if self
            .volatile
            .iter()
            .zip(additional)
            .any(|(current, extra)| {
                current.saturating_add(extra) > super::staging::STAGING_CAP as u64
            })
        {
            return Err(LiteError::Backpressure { detail: "FTS staging capacity reached; flush or acknowledge pending operations before retrying".into() });
        }
        Ok(())
    }
}

use std::sync::atomic::{AtomicBool, Ordering};

pub(super) struct Shared {
    pub state: Mutex<Admission>,
    pub full: AtomicBool,
    pub io: Arc<AsyncMutex<()>>,
    pub changed: Notify,
    pub lifecycle: Arc<RwLock<()>>,
    #[cfg(test)]
    pub publication_hook: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Shared {
    pub fn sync_full(&self, state: &Admission) {
        self.full.store(state.is_saturated(), Ordering::Release);
    }
}

/// FTS admission preserves one index/delete order while source writes await IO.
pub struct FtsOutbound<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) shared: Arc<Shared>,
}
impl<S: StorageEngine> FtsOutbound<S> {
    pub fn is_full(&self) -> bool {
        self.shared.full.load(Ordering::Acquire)
    }

    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(
            storage,
            super::super::durable_queue::DurableOutboundQueue::<S>::DEFAULT_CAP,
        )
        .await
    }
    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        let mut admission = super::recovery::recover(storage.as_ref()).await?;
        admission.cap = cap;
        let full = AtomicBool::new(admission.is_saturated());
        Ok(Self {
            storage,
            shared: Arc::new(Shared {
                state: Mutex::new(admission),
                full,
                io: Arc::new(AsyncMutex::new(())),
                changed: Notify::new(),
                lifecycle: Arc::new(RwLock::new(())),
                #[cfg(test)]
                publication_hook: Mutex::new(None),
            }),
        })
    }
    #[cfg(test)]
    pub(super) fn set_publication_hook(&self, hook: impl FnOnce() + Send + 'static) {
        *self.shared.publication_hook.lock_or_recover() = Some(Box::new(hook));
    }

    pub fn seal(&self) {
        self.shared.state.lock_or_recover().sealed = true;
        self.shared.changed.notify_waiters();
    }
    pub async fn seal_and_drain(&self) {
        self.seal();
        let _lifecycle = self.shared.lifecycle.write().await;
        let _io = self.shared.io.lock().await;
    }
    pub(crate) async fn admit_ack(&self) -> Result<OwnedRwLockReadGuard<()>, LiteError> {
        self.shared.state.lock_or_recover().check()?;
        let guard = Arc::clone(&self.shared.lifecycle).read_owned().await;
        self.shared.state.lock_or_recover().check()?;
        Ok(guard)
    }
}
pub(super) fn index(namespace: Namespace) -> Result<usize, LiteError> {
    match namespace {
        Namespace::FtsIndexPending => Ok(0),
        Namespace::FtsDeletePending => Ok(1),
        _ => Err(invalid("unexpected pending namespace")),
    }
}
