// SPDX-License-Identifier: Apache-2.0

//! Enqueue owns admission through persistence and exact outcome checking.

use std::sync::Arc;

use nodedb_types::Namespace;

use super::{
    PendingVectorDelete, PendingVectorInsert, PendingVectorOperation, VectorOutbound,
    recovery::{HIGH_WATER_KEY, advance},
};
use crate::{
    error::LiteError,
    storage::engine::{StorageEngine, WriteOp},
};

impl<S: StorageEngine> VectorOutbound<S> {
    pub async fn enqueue_insert(
        &self,
        collection: &str,
        id: &str,
        vector: Vec<f32>,
        dim: usize,
        field_name: &str,
    ) -> Result<(), LiteError> {
        self.enqueue(PendingVectorOperation::Insert {
            key: Vec::new(),
            entry: PendingVectorInsert {
                batch_id: 0,
                collection: collection.to_owned(),
                id: id.to_owned(),
                vector,
                dim,
                field_name: field_name.to_owned(),
                seq: 0,
            },
        })
        .await
    }

    pub async fn enqueue_delete(
        &self,
        collection: &str,
        id: &str,
        field_name: &str,
    ) -> Result<(), LiteError> {
        self.enqueue(PendingVectorOperation::Delete {
            key: Vec::new(),
            entry: PendingVectorDelete {
                batch_id: 0,
                collection: collection.to_owned(),
                id: id.to_owned(),
                field_name: field_name.to_owned(),
                seq: 0,
            },
        })
        .await
    }

    async fn enqueue(&self, mut operation: PendingVectorOperation) -> Result<(), LiteError> {
        self.check_open()?;
        let mut admission = self.enter_admission().await?;
        self.check_open()?;
        admission.check()?;
        let namespace = operation.namespace();
        let current = self.current_count(&mut admission, namespace).await?;
        let next_count = current
            .checked_add(1)
            .ok_or_else(|| super::types::invalid("pending count exceeds u64"))?;
        if current >= self.cap as u64 {
            return Err(LiteError::Backpressure {
                detail: format!(
                    "vector outbound queue {namespace:?} full ({current} pending, cap {}); retry after Origin acknowledges pending operations",
                    self.cap
                ),
            });
        }
        let batch_id = admission.next_batch;
        let next_batch = advance(batch_id)?;
        let durable_id = match operation {
            PendingVectorOperation::Insert { .. } => admission.next_insert,
            PendingVectorOperation::Delete { .. } => admission.next_delete,
        };
        let next_key = advance(durable_id)?;
        let key = durable_id.to_be_bytes().to_vec();
        match &mut operation {
            PendingVectorOperation::Insert { entry, .. } => {
                entry.batch_id = batch_id;
            }
            PendingVectorOperation::Delete { entry, .. } => {
                entry.batch_id = batch_id;
            }
        }
        let payload = operation.encode()?;
        drop(operation);
        let expected_high_water = batch_id.to_be_bytes().to_vec();
        let prior_high_water = admission.high_water.clone();
        let writes = vec![
            WriteOp::Put {
                ns: namespace,
                key: key.clone(),
                value: payload.clone(),
            },
            WriteOp::Put {
                ns: Namespace::Meta,
                key: HIGH_WATER_KEY.to_vec(),
                value: expected_high_water.clone(),
            },
        ];
        admission.fence = Some("vector outbound enqueue stopped before its durable outcome resolved; close and reopen before syncing or writing vectors".into());
        let storage = Arc::clone(&self.storage);
        let (send, receive) = tokio::sync::oneshot::channel();
        crate::runtime::spawn(async move {
            let outcome = match storage.batch_write(&writes).await {
                Ok(()) => Ok(()),
                Err(error) => {
                    let actual_payload = storage.get(namespace, &key).await;
                    let actual_high_water = storage.get(Namespace::Meta, HIGH_WATER_KEY).await;
                    match (actual_payload, actual_high_water) {
                        (Ok(Some(actual)), Ok(Some(high_water)))
                            if actual == payload && high_water == expected_high_water =>
                        {
                            Ok(())
                        }
                        (Ok(None), Ok(high_water)) if high_water == prior_high_water => {
                            admission.fence = None;
                            Err(error)
                        }
                        _ => {
                            let detail = format!(
                                "vector outbound enqueue {namespace:?} key {key:02x?} has an unresolved storage outcome after {error}; close and reopen the database before syncing or writing vectors"
                            );
                            admission.fence = Some(detail.clone());
                            Err(LiteError::Storage { detail })
                        }
                    }
                }
            };
            if outcome.is_ok() {
                admission.fence = None;
                admission.next_batch = next_batch;
                match namespace {
                    Namespace::VectorInsertPending => {
                        admission.next_insert = next_key;
                        admission.insert_count.value = next_count;
                    }
                    Namespace::VectorDeletePending => {
                        admission.next_delete = next_key;
                        admission.delete_count.value = next_count;
                    }
                    _ => {}
                }
                admission.sync_full();
                admission.high_water = Some(expected_high_water);
            }
            let _ = send.send(outcome);
        });
        receive.await.map_err(|error| LiteError::JoinError {
            detail: format!(
                "vector outbound enqueue task stopped: {error}; close and reopen before retrying"
            ),
        })?
    }
}
