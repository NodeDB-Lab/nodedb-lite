// SPDX-License-Identifier: Apache-2.0

//! Ordered durable prefixes and ACK correlation.

#[cfg(test)]
use std::collections::HashSet;

use nodedb_types::Namespace;

use super::{PendingVectorOperation, VectorOutbound, types::invalid};
use crate::{error::LiteError, storage::engine::StorageEngine};

#[cfg(test)]
use super::{PendingVectorDelete, PendingVectorInsert};
use crate::storage::engine::WriteOp;

impl<S: StorageEngine> VectorOutbound<S> {
    /// Select one bounded durable window before excluding in-flight entries.
    pub async fn drain_operations(
        &self,
        limit: usize,
    ) -> Result<Vec<PendingVectorOperation>, LiteError> {
        self.check_source()?;
        if limit == 0 {
            return Ok(Vec::new());
        }
        let admission = self.enter_admission().await?;
        admission.check()?;
        let mut operations = self
            .read_kind(Namespace::VectorInsertPending, limit)
            .await?;
        operations.extend(
            self.read_kind(Namespace::VectorDeletePending, limit)
                .await?,
        );
        operations.sort_unstable_by_key(PendingVectorOperation::batch_id);
        if operations
            .windows(2)
            .any(|pair| pair[0].batch_id() == pair[1].batch_id())
        {
            return Err(invalid("duplicate batch ID across pending kinds"));
        }
        operations.truncate(limit);
        let inserts = self.in_flight_inserts.lock().await;
        let deletes = self.in_flight_deletes.lock().await;
        operations.retain(|operation| match operation {
            PendingVectorOperation::Insert { key, entry } => {
                inserts.get(&entry.batch_id) != Some(key)
            }
            PendingVectorOperation::Delete { key, entry } => {
                deletes.get(&entry.batch_id) != Some(key)
            }
        });
        Ok(operations)
    }

    async fn read_kind(
        &self,
        namespace: Namespace,
        limit: usize,
    ) -> Result<Vec<PendingVectorOperation>, LiteError> {
        self.storage
            .scan_range(namespace, &[], limit)
            .await?
            .into_iter()
            .map(|(key, payload)| PendingVectorOperation::decode(namespace, key, &payload))
            .collect()
    }

    #[cfg(test)]
    pub async fn drain_inserts(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingVectorInsert)>, LiteError> {
        let admission = self.enter_admission().await?;
        admission.check()?;
        let in_flight: HashSet<_> = self
            .in_flight_inserts
            .lock()
            .await
            .values()
            .cloned()
            .collect();
        Ok(self
            .read_kind(Namespace::VectorInsertPending, limit)
            .await?
            .into_iter()
            .filter_map(|operation| match operation {
                PendingVectorOperation::Insert { key, entry } if !in_flight.contains(&key) => {
                    Some((key, entry))
                }
                _ => None,
            })
            .collect())
    }

    #[cfg(test)]
    pub async fn drain_deletes(
        &self,
        limit: usize,
    ) -> Result<Vec<(Vec<u8>, PendingVectorDelete)>, LiteError> {
        let admission = self.enter_admission().await?;
        admission.check()?;
        let in_flight: HashSet<_> = self
            .in_flight_deletes
            .lock()
            .await
            .values()
            .cloned()
            .collect();
        Ok(self
            .read_kind(Namespace::VectorDeletePending, limit)
            .await?
            .into_iter()
            .filter_map(|operation| match operation {
                PendingVectorOperation::Delete { key, entry } if !in_flight.contains(&key) => {
                    Some((key, entry))
                }
                _ => None,
            })
            .collect())
    }

    pub async fn mark_insert_in_flight(&self, batch_id: u64, key: Vec<u8>) {
        self.in_flight_inserts.lock().await.insert(batch_id, key);
    }
    pub async fn mark_delete_in_flight(&self, batch_id: u64, key: Vec<u8>) {
        self.in_flight_deletes.lock().await.insert(batch_id, key);
    }
    pub(super) async fn in_flight_key(
        &self,
        batch_id: u64,
        namespace: Namespace,
    ) -> Result<Option<Vec<u8>>, LiteError> {
        match namespace {
            Namespace::VectorInsertPending => {
                Ok(self.in_flight_inserts.lock().await.get(&batch_id).cloned())
            }
            Namespace::VectorDeletePending => {
                Ok(self.in_flight_deletes.lock().await.get(&batch_id).cloned())
            }
            _ => Err(invalid("ACK names an unexpected pending namespace")),
        }
    }

    /// Read ACK ownership without removing it before durable retirement.
    #[cfg(test)]
    pub async fn in_flight_operation(
        &self,
        batch_id: u64,
        namespace: Namespace,
    ) -> Result<Option<PendingVectorOperation>, LiteError> {
        let mut admission = self.enter_admission().await?;
        admission.check()?;
        let key = self.in_flight_key(batch_id, namespace).await?;
        let Some(key) = key else {
            return Ok(None);
        };
        let Some(payload) = self.storage.get(namespace, &key).await? else {
            admission.count_mut(namespace)?.dirty = true;
            return Ok(None);
        };
        let operation = PendingVectorOperation::decode(namespace, key, &payload)?;
        if operation.batch_id() != batch_id {
            return Err(invalid("in-flight batch ID contradicts durable payload"));
        }
        Ok(Some(operation))
    }

    /// Publish retirement only after storage proves the exact record is gone.
    pub async fn complete_in_flight(
        &self,
        batch_id: u64,
        namespace: Namespace,
        expected_key: &[u8],
    ) -> Result<(), LiteError> {
        self.check_source()?;
        let mut in_flight = match namespace {
            Namespace::VectorInsertPending => self.in_flight_inserts.lock().await,
            Namespace::VectorDeletePending => self.in_flight_deletes.lock().await,
            _ => return Err(invalid("ACK names an unexpected pending namespace")),
        };
        if in_flight
            .get(&batch_id)
            .is_some_and(|key| key == expected_key)
        {
            in_flight.remove(&batch_id);
        }
        Ok(())
    }

    pub async fn clear_in_flight(&self) {
        self.in_flight_inserts.lock().await.clear();
        self.in_flight_deletes.lock().await.clear();
    }

    /// Drop every queued insert and delete of `collection`, sent or not, and
    /// their in-flight records: Origin purged it, so none can apply.
    /// Returns the number dropped.
    pub async fn discard_collection(&self, collection: &str) -> Result<usize, LiteError> {
        self.check_source()?;
        let mut admission = self.enter_admission().await?;
        admission.check()?;
        let mut dropped = 0;
        for namespace in [
            Namespace::VectorInsertPending,
            Namespace::VectorDeletePending,
        ] {
            let doomed: Vec<PendingVectorOperation> = self
                .read_kind(namespace, usize::MAX)
                .await?
                .into_iter()
                .filter(|operation| operation.collection() == collection)
                .collect();
            if doomed.is_empty() {
                continue;
            }
            admission.count_mut(namespace)?.dirty = true;
            let writes = doomed
                .iter()
                .map(|operation| WriteOp::Delete {
                    ns: namespace,
                    key: operation.durable_key().to_vec(),
                })
                .collect::<Vec<_>>();
            // The fence stays when the write fails: its outcome is unknown.
            admission.fence = Some(
                "vector purge retirement stopped before its outcome resolved; reopen before \
                 writing"
                    .into(),
            );
            self.storage.batch_write(&writes).await?;
            admission.fence = None;
            let mut in_flight = match namespace {
                Namespace::VectorInsertPending => self.in_flight_inserts.lock().await,
                _ => self.in_flight_deletes.lock().await,
            };
            in_flight.retain(|_, key| {
                !doomed
                    .iter()
                    .any(|operation| operation.durable_key() == key.as_slice())
            });
            dropped += doomed.len();
        }
        Ok(dropped)
    }

    #[cfg(test)]
    pub async fn ack_insert_keys(&self, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        self.ack_keys(Namespace::VectorInsertPending, keys).await
    }
    #[cfg(test)]
    pub async fn ack_delete_keys(&self, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        self.ack_keys(Namespace::VectorDeletePending, keys).await
    }

    #[cfg(test)]
    async fn ack_keys(&self, namespace: Namespace, keys: &[Vec<u8>]) -> Result<(), LiteError> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut admission = self.enter_admission().await?;
        admission.check()?;
        admission.count_mut(namespace)?.dirty = true;
        let writes = keys
            .iter()
            .map(|key| WriteOp::Delete {
                ns: namespace,
                key: key.clone(),
            })
            .collect::<Vec<_>>();
        admission.fence = Some(
            "vector test retirement stopped before its outcome resolved; reopen before writing"
                .into(),
        );
        let outcome = self.storage.batch_write(&writes).await;
        admission.fence = None;
        outcome
    }
}
