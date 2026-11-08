// SPDX-License-Identifier: Apache-2.0

//! Owned FTS batch preparation and synchronous publication.

use super::{
    FtsOutbound, PendingFtsDelete, PendingFtsIndex,
    staging::{STAGING_CAP, Staging},
};
use crate::{
    error::LiteError,
    nodedb::lock_ext::LockExt,
    storage::engine::{StorageEngine, WriteOp},
};
use nodedb_types::Namespace;
use std::sync::{Arc, Mutex};
use tokio::sync::OwnedMutexGuard;

pub(super) type Barriers = Arc<Mutex<(Option<[u8; 8]>, Option<[u8; 8]>)>>;

/// Unpublished entries owned by the source transaction until commit completes.
/// Drop before commit releases admission without making entries visible.
#[must_use]
pub struct PreparedFtsEntries {
    writes: Vec<WriteOp>,
    indexes: Arc<Staging<PendingFtsIndex>>,
    deletes: Arc<Staging<PendingFtsDelete>>,
    index_keys: Vec<[u8; 8]>,
    delete_keys: Vec<[u8; 8]>,
    barriers: Barriers,
    _spill: OwnedMutexGuard<()>,
}

impl PreparedFtsEntries {
    /// Move durable operations into the source transaction's atomic batch.
    pub fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// Publish after the source transaction commits, without IO or allocation.
    pub fn publish(self) {
        self.indexes.publish_prefix(&self.index_keys);
        self.deletes.publish_prefix(&self.delete_keys);
    }
}

impl Drop for PreparedFtsEntries {
    fn drop(&mut self) {
        *self.barriers.lock_or_recover() = (None, None);
    }
}

impl<S: StorageEngine> FtsOutbound<S> {
    /// Prepare document entries and unpersisted staging for one atomic source batch.
    /// Empty fields encode a document delete using the existing outbound format.
    pub async fn prepare_document_entries(
        &self,
        collection: &str,
        entries: &[(String, Vec<(String, String)>)],
    ) -> Result<PreparedFtsEntries, LiteError> {
        if entries.len() > STAGING_CAP {
            return Err(LiteError::Backpressure {
                detail: format!(
                    "FTS preparation exceeds {STAGING_CAP} entries: split the source batch"
                ),
            });
        }
        let spill = Arc::clone(&self.flush_mutex).lock_owned().await;
        // ACKs serialize only with capture, then proceed while source storage awaits.
        let _capture = self.ack_prepare_mutex.lock().await;
        let indexes = self.staging_indexes.capture(&self.durable_indexes)?;
        let deletes = self.staging_deletes.capture(&self.durable_deletes)?;
        let mut writes = Vec::new();
        let mut index_count = 0;
        let mut delete_count = 0;
        for (key, entry) in &indexes {
            if self
                .storage
                .get(Namespace::FtsIndexPending, key)
                .await?
                .is_none()
            {
                writes.push(encode(Namespace::FtsIndexPending, *key, &**entry)?);
                index_count += 1;
            }
        }
        for (key, entry) in &deletes {
            if self
                .storage
                .get(Namespace::FtsDeletePending, key)
                .await?
                .is_none()
            {
                writes.push(encode(Namespace::FtsDeletePending, *key, &**entry)?);
                delete_count += 1;
            }
        }
        let mut index_barrier = indexes.first().map(|(key, _)| *key);
        let mut delete_barrier = deletes.first().map(|(key, _)| *key);
        for (doc_id, fields) in entries {
            let batch_id = self.next_batch_id()?;
            if fields.is_empty() {
                let key = self.durable_deletes.reserve_key()?;
                delete_barrier = delete_barrier.or(Some(key));
                let entry = PendingFtsDelete {
                    batch_id,
                    collection: collection.into(),
                    doc_id: doc_id.clone(),
                    seq: 0,
                };
                writes.push(encode(Namespace::FtsDeletePending, key, &entry)?);
                delete_count += 1;
            } else {
                let key = self.durable_indexes.reserve_key()?;
                index_barrier = index_barrier.or(Some(key));
                let entry = PendingFtsIndex {
                    batch_id,
                    collection: collection.into(),
                    doc_id: doc_id.clone(),
                    fields: fields.clone(),
                    seq: 0,
                };
                writes.push(encode(Namespace::FtsIndexPending, key, &entry)?);
                index_count += 1;
            }
        }
        self.durable_indexes.ensure_room(index_count).await?;
        self.durable_deletes.ensure_room(delete_count).await?;
        *self.barriers.lock_or_recover() = (index_barrier, delete_barrier);
        Ok(PreparedFtsEntries {
            writes,
            indexes: Arc::clone(&self.staging_indexes),
            deletes: Arc::clone(&self.staging_deletes),
            index_keys: indexes.iter().map(|(key, _)| *key).collect(),
            delete_keys: deletes.iter().map(|(key, _)| *key).collect(),
            barriers: Arc::clone(&self.barriers),
            _spill: spill,
        })
    }
}

fn encode<T: zerompk::ToMessagePack>(
    ns: Namespace,
    key: [u8; 8],
    entry: &T,
) -> Result<WriteOp, LiteError> {
    let value = zerompk::to_msgpack_vec(entry).map_err(|error| LiteError::Serialization {
        detail: format!("FTS prepared outbound encode: {error}"),
    })?;
    Ok(WriteOp::Put {
        ns,
        key: key.to_vec(),
        value,
    })
}
