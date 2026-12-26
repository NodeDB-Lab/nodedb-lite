// SPDX-License-Identifier: Apache-2.0

//! Shared admission and durable queue identity.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Mutex, OwnedMutexGuard, OwnedRwLockReadGuard, RwLock, watch};

use super::{counts::QueueCount, recovery};
use crate::{error::LiteError, storage::engine::StorageEngine};

pub(super) struct Admission {
    pub next_batch: u64,
    pub next_insert: u64,
    pub next_delete: u64,
    pub high_water: Option<Vec<u8>>,
    pub insert_count: QueueCount,
    pub delete_count: QueueCount,
    pub cap: usize,
    pub full: Arc<AtomicBool>,
    pub fence: Option<String>,
}

impl Admission {
    pub fn sync_full(&self) {
        let saturated = self.insert_count.value >= self.cap as u64
            || self.delete_count.value >= self.cap as u64;
        self.full.store(saturated, Ordering::Release);
    }

    pub fn check(&self) -> Result<(), LiteError> {
        match &self.fence {
            Some(detail) => Err(LiteError::Storage {
                detail: detail.clone(),
            }),
            None => Ok(()),
        }
    }
}

/// Durable vector operations share admission and batch IDs across both kinds.
pub struct VectorOutbound<S: StorageEngine> {
    pub(super) storage: Arc<S>,
    pub(super) cap: usize,
    pub(super) full: Arc<AtomicBool>,
    pub(super) sealed: AtomicBool,
    pub(super) admission: Arc<Mutex<Admission>>,
    pub(super) source_fence: watch::Sender<Option<String>>,
    ack_lifecycle: Arc<RwLock<()>>,
    pub(super) in_flight_inserts: Mutex<HashMap<u64, Vec<u8>>>,
    pub(super) in_flight_deletes: Mutex<HashMap<u64, Vec<u8>>>,
}

impl<S: StorageEngine> VectorOutbound<S> {
    pub fn is_full(&self) -> bool {
        self.full.load(Ordering::Acquire)
    }

    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(
            storage,
            super::super::durable_queue::DurableOutboundQueue::<S>::DEFAULT_CAP,
        )
        .await
    }

    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        let mut admission = recovery::recover(storage.as_ref()).await?;
        let full = Arc::new(AtomicBool::new(false));
        admission.cap = cap;
        admission.full = Arc::clone(&full);
        admission.sync_full();
        Ok(Self {
            storage,
            cap,
            full,
            sealed: AtomicBool::new(false),
            admission: Arc::new(Mutex::new(admission)),
            source_fence: watch::channel(None).0,
            ack_lifecycle: Arc::new(RwLock::new(())),
            in_flight_inserts: Mutex::new(HashMap::new()),
            in_flight_deletes: Mutex::new(HashMap::new()),
        })
    }

    /// Stop accepting outbound operations without cancelling admitted writes.
    pub fn seal(&self) {
        self.sealed.store(true, Ordering::Release);
    }

    /// Wait for admitted enqueues and ACK tasks before runtime shutdown.
    pub async fn seal_and_drain(&self) {
        self.seal();
        let _ack_lifecycle = self.ack_lifecycle.write().await;
        let _admission = self.admission.lock().await;
    }

    /// Admit one owned ACK before its durable lookup or task handoff.
    pub(crate) async fn admit_ack(&self) -> Result<OwnedRwLockReadGuard<()>, LiteError> {
        self.check_open()?;
        let admission = Arc::clone(&self.ack_lifecycle).read_owned().await;
        self.check_open()?;
        Ok(admission)
    }

    pub(super) fn check_open(&self) -> Result<(), LiteError> {
        self.check_source()?;
        if self.sealed.load(Ordering::Acquire) {
            return Err(LiteError::Backpressure {
                detail: "vector outbound is closing; reopen the database before writing vectors"
                    .into(),
            });
        }
        Ok(())
    }

    pub(super) fn check_source(&self) -> Result<(), LiteError> {
        match self.source_fence.borrow().as_ref() {
            Some(detail) => Err(LiteError::Storage {
                detail: detail.clone(),
            }),
            None => Ok(()),
        }
    }

    /// Unknown source outcomes wake operations already waiting for admission.
    pub(super) async fn enter_admission(&self) -> Result<OwnedMutexGuard<Admission>, LiteError> {
        let mut changed = self.source_fence.subscribe();
        loop {
            self.check_source()?;
            tokio::select! {
                admission = Arc::clone(&self.admission).lock_owned() => {
                    self.check_source()?;
                    admission.check()?;
                    return Ok(admission);
                }
                _ = changed.changed() => {}
            }
        }
    }
}
