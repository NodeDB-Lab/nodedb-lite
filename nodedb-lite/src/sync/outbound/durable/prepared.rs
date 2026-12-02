//! Prepared queue allocation retains its serialized IO lease through publication.

use super::{
    codec::{self, invalid},
    state::DurableOutboundQueue,
};
use crate::{
    error::LiteError,
    nodedb::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;
use tokio::sync::OwnedMutexGuard;

#[must_use]
pub struct PreparedQueueBatch<S: StorageEngine> {
    queue: DurableOutboundQueue<S>,
    _lease: OwnedMutexGuard<()>,
    writes: Vec<WriteOp>,
    metadata_key: Vec<u8>,
    prior_high_water: u64,
    next_high_water: u64,
    next_count: u64,
    /// The first key a removal batch deletes. After a write error its
    /// absence shows the batch committed. `None` for an allocation.
    removal_probe: Option<Vec<u8>>,
    armed: bool,
}
impl<S: StorageEngine> DurableOutboundQueue<S> {
    pub async fn prepare<F>(
        &self,
        count: usize,
        encode: F,
    ) -> Result<PreparedQueueBatch<S>, LiteError>
    where
        F: FnOnce(&[u64]) -> Result<Vec<Vec<u8>>, LiteError>,
    {
        let lease = self.enter().await?;
        let prior_high_water = self.high_water();
        prior_high_water
            .checked_add(count as u64)
            .ok_or_else(|| LiteError::Backpressure {
                detail: "outbound ID counter exhausted: create a new database before writing"
                    .into(),
            })?;
        let ids: Vec<_> = (0..count)
            .map(|offset| prior_high_water + offset as u64 + 1)
            .collect();
        self.prepare_leased(lease, &ids, encode)
    }

    /// Wait for this queue's IO lease. A queue that shares one ID order with
    /// another takes both leases before it reads either high water.
    pub(crate) async fn lease(&self) -> Result<OwnedMutexGuard<()>, LiteError> {
        self.enter().await
    }

    /// The highest ID this queue holds or held. Read it under the lease.
    pub(crate) fn high_water(&self) -> u64 {
        self.shared.state.lock_or_recover().high_water
    }

    /// Prepare one entry per ID of `ids` under `lease`, this queue's IO
    /// lease. The IDs ascend and exceed the queue's high water. They need
    /// not be contiguous, so two queues can share one ID order.
    pub(crate) fn prepare_leased<F>(
        &self,
        lease: OwnedMutexGuard<()>,
        ids: &[u64],
        encode: F,
    ) -> Result<PreparedQueueBatch<S>, LiteError>
    where
        F: FnOnce(&[u64]) -> Result<Vec<Vec<u8>>, LiteError>,
    {
        let count = ids.len();
        self.room(count)?;
        let (prior_high_water, current_count) = {
            let state = self.shared.state.lock_or_recover();
            (state.high_water, state.count)
        };
        let mut next_high_water = prior_high_water;
        for &id in ids {
            if id <= next_high_water {
                return Err(invalid(
                    "prepared outbound IDs must ascend above the queue's high water",
                ));
            }
            next_high_water = id;
        }
        let payloads = encode(ids)?;
        if payloads.len() != count {
            return Err(invalid(
                "prepared outbound payload count differs from reserved IDs",
            ));
        }
        let metadata_key = codec::high_water_key(self.namespace)?;
        let mut writes = Vec::with_capacity(count + 1);
        for (id, payload) in ids.iter().zip(payloads) {
            let key = id.to_be_bytes().to_vec();
            let entry = codec::check(self.namespace, key, payload)?;
            if entry.seq != 0 {
                return Err(invalid("new outbound entry already has a stream sequence"));
            }
            writes.push(WriteOp::Put {
                ns: self.namespace,
                key: entry.key,
                value: entry.payload,
            });
        }
        if count != 0 {
            writes.push(WriteOp::Put {
                ns: Namespace::Meta,
                key: metadata_key.clone(),
                value: next_high_water.to_be_bytes().to_vec(),
            });
        }
        Ok(PreparedQueueBatch {
            queue: self.clone(),
            _lease: lease,
            writes,
            metadata_key,
            prior_high_water,
            next_high_water,
            next_count: current_count + count as u64,
            removal_probe: None,
            armed: false,
        })
    }

    /// Prepare the deletion of the entries at `keys` under `lease`, this
    /// queue's IO lease. The high water stays. The count drops by one per
    /// key once the batch publishes.
    pub(super) fn prepare_removal_leased(
        &self,
        lease: OwnedMutexGuard<()>,
        keys: Vec<Vec<u8>>,
    ) -> Result<PreparedQueueBatch<S>, LiteError> {
        let (high_water, current_count) = {
            let state = self.shared.state.lock_or_recover();
            (state.high_water, state.count)
        };
        let next_count = current_count
            .checked_sub(keys.len() as u64)
            .ok_or_else(|| invalid("outbound count is below the entries staged for removal"))?;
        let removal_probe = keys.first().cloned();
        let writes = keys
            .into_iter()
            .map(|key| WriteOp::Delete {
                ns: self.namespace,
                key,
            })
            .collect();
        Ok(PreparedQueueBatch {
            queue: self.clone(),
            _lease: lease,
            writes,
            metadata_key: codec::high_water_key(self.namespace)?,
            prior_high_water: high_water,
            next_high_water: high_water,
            next_count,
            removal_probe,
            armed: false,
        })
    }
}
impl<S: StorageEngine> PreparedQueueBatch<S> {
    pub fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }
    pub fn before_io(&mut self) {
        self.armed = true;
    }
    pub fn publish(mut self) {
        let mut state = self.queue.shared.state.lock_or_recover();
        state.high_water = self.next_high_water;
        state.count = self.next_count;
        self.armed = false;
    }
    pub fn abort(mut self) {
        self.armed = false;
    }
    pub fn fence_unknown(&mut self) {
        self.armed = true;
        self.queue.fence(
            "outbound source outcome is unresolved: close and reopen before writing or syncing",
        );
    }
    pub fn abandon(mut self) {
        if !self.queue.shared.state.lock_or_recover().sealed {
            self.queue.fence("outbound unresolved source abandoned before closure: close and reopen before writing or syncing");
        }
        self.armed = false;
    }
    pub async fn execute(mut self) -> Result<(), LiteError> {
        let writes = self.take_writes();
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            self.before_io();
            let outcome = self.queue.storage.batch_write(&writes).await;
            let outcome = match outcome {
                Ok(()) => Ok(()),
                Err(error) => {
                    // A removal resolves by its first key: absent means the
                    // atomic batch committed. An allocation resolves by its
                    // high water.
                    let resolved = match self.removal_probe.clone() {
                        Some(probe) => {
                            match self.queue.storage.get(self.queue.namespace, &probe).await {
                                Ok(None) => Ok(Ok(())),
                                Ok(Some(_)) => Ok(Err(error)),
                                actual => Err((error, format!("{actual:?}"))),
                            }
                        }
                        None => {
                            let actual = self
                                .queue
                                .storage
                                .get(Namespace::Meta, &self.metadata_key)
                                .await;
                            let prior = if self.prior_high_water == 0 {
                                None
                            } else {
                                Some(self.prior_high_water.to_be_bytes().to_vec())
                            };
                            match actual {
                                Ok(Some(actual))
                                    if actual == self.next_high_water.to_be_bytes() =>
                                {
                                    Ok(Ok(()))
                                }
                                Ok(actual) if actual == prior => Ok(Err(error)),
                                actual => Err((error, format!("{actual:?}"))),
                            }
                        }
                    };
                    match resolved {
                        Ok(outcome) => outcome,
                        Err((error, actual)) => {
                            self.fence_unknown();
                            let _ = send.send(Err(LiteError::Storage { detail: format!("outbound batch outcome unresolved after {error}: {actual}: close and reopen before writing or syncing") }));
                            self.queue.closed().await;
                            self.abandon();
                            return;
                        }
                    }
                }
            };
            match outcome {
                Ok(()) => {
                    self.publish();
                    let _ = send.send(Ok(()));
                }
                Err(error) => {
                    self.abort();
                    let _ = send.send(Err(error));
                }
            }
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: error.to_string(),
        })?
    }
}
impl<S: StorageEngine> Drop for PreparedQueueBatch<S> {
    fn drop(&mut self) {
        if self.armed {
            self.queue.fence("outbound IO stopped before its outcome resolved: close and reopen before writing or syncing");
        }
    }
}
