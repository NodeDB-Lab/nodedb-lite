// SPDX-License-Identifier: Apache-2.0

//! Shared admission and durable queue identity.

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{Mutex, OwnedRwLockReadGuard, RwLock};

use super::{counts::QueueCount, recovery};
use crate::{error::LiteError, storage::engine::StorageEngine};

pub(super) struct Admission {
    pub next_batch: u64,
    pub next_insert: u64,
    pub next_delete: u64,
    pub high_water: Option<Vec<u8>>,
    pub insert_count: QueueCount,
    pub delete_count: QueueCount,
    pub fence: Option<String>,
}

impl Admission {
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
    pub(super) sealed: AtomicBool,
    pub(super) admission: Arc<Mutex<Admission>>,
    ack_lifecycle: Arc<RwLock<()>>,
    pub(super) in_flight_inserts: Mutex<HashMap<u64, Vec<u8>>>,
    pub(super) in_flight_deletes: Mutex<HashMap<u64, Vec<u8>>>,
}

impl<S: StorageEngine> VectorOutbound<S> {
    pub async fn open(storage: Arc<S>) -> Result<Self, LiteError> {
        Self::open_with_cap(
            storage,
            super::super::durable_queue::DurableOutboundQueue::<S>::DEFAULT_CAP,
        )
        .await
    }

    pub async fn open_with_cap(storage: Arc<S>, cap: usize) -> Result<Self, LiteError> {
        let admission = recovery::recover(storage.as_ref()).await?;
        Ok(Self {
            storage,
            cap,
            sealed: AtomicBool::new(false),
            admission: Arc::new(Mutex::new(admission)),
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
        if self.sealed.load(Ordering::Acquire) {
            return Err(LiteError::Backpressure {
                detail: "vector outbound is closing; reopen the database before writing vectors"
                    .into(),
            });
        }
        Ok(())
    }
}
