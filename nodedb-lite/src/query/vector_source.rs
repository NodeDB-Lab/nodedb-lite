// SPDX-License-Identifier: Apache-2.0
//! One durable commit for a vector API write and the CRDT rows it attaches to.
//!
//! The batch holds the row changes, the history versions of a bitemporal
//! collection, the derived text and sparse writes, the vector source rows,
//! the advanced vector config, and the outbound queue entries. The live graph,
//! sidecar and spans take the change in place only after that batch commits.

use std::sync::Arc;

use crate::engine::crdt::CrdtField;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::prepared_source::{
    PreparedVectorSource, VectorPreparationLease, VectorSourceMutation,
};
use crate::engine::vector::row::{DetachWrite, VECTOR_FIELD_TAG, VectorSlot, detach_write};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;
#[cfg(not(target_arch = "wasm32"))]
use crate::sync::outbound::vector::{
    PendingVectorDelete, PendingVectorInsert, PendingVectorOperation,
};
use loro::LoroValue;

/// One vector change of a commit.
pub(crate) enum VectorChange<'a> {
    Upsert { id: &'a str, vector: &'a [f32] },
    Delete { id: &'a str },
}

/// A vector write between its native row staging and its durable commit.
pub(crate) struct VectorSourceCommit {
    history: HistoryWrite,
    lease: VectorPreparationLease,
    collection: String,
    key: VectorIndexKey,
}

impl VectorSourceCommit {
    /// Take the vector lease, then the native candidate, as every vector source does.
    pub(crate) async fn begin<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        permit: &TextMutationPermit,
        collection: &str,
        key: VectorIndexKey,
    ) -> Result<Self, LiteError> {
        // A block stages vector writes through its SQL statements only. This
        // write would commit outside the block and wait for the block's lease.
        if engine.txn_blocks.block_for(permit).is_some() {
            return Err(crate::error::TxnError::NotInTransactionBlock {
                statement: format!("a vector API write to '{collection}'"),
            }
            .into());
        }
        let lease = engine.vector_state.prepare_source_lease().await;
        let history = HistoryWrite::begin(engine, permit, collection).await?;
        Ok(Self {
            history,
            lease,
            collection: collection.to_owned(),
            key,
        })
    }

    /// The candidate that stages this write's CRDT rows.
    pub(crate) fn history(&mut self) -> &mut HistoryWrite {
        &mut self.history
    }

    /// Stage the row change that detaches `slot` from `id`'s row, as [`detach_write`] decides.
    ///
    /// The vectors still attached are read before this commit unbinds `slot`.
    /// Returns whether the row existed.
    pub(crate) fn stage_detach<S: StorageEngine>(
        &mut self,
        engine: &LiteQueryEngine<S>,
        id: &str,
        slot: VectorSlot<'_>,
        vector_primary: bool,
    ) -> Result<bool, LiteError> {
        let mut remaining = engine
            .vector_state
            .vector_id_map
            .lock_or_recover()
            .attached_vectors(&self.collection, id);
        match slot {
            VectorSlot::Base => remaining.base = false,
            VectorSlot::Named(field) => remaining.named.retain(|named| named.as_str() != field),
        }
        let mut crdt = engine.crdt.lock_or_recover();
        let row = crdt.read(&self.collection, id);
        let existed = row.is_some();
        let write = row.map_or(DetachWrite::Unchanged, |row| {
            detach_write(&row, slot, &remaining, vector_primary)
        });
        let retag: Vec<CrdtField<'_>> = match &write {
            DetachWrite::Retag(other) => {
                vec![(VECTOR_FIELD_TAG, LoroValue::String(other.as_str().into()))]
            }
            DetachWrite::Unchanged | DetachWrite::DeleteRow | DetachWrite::RemoveFields(_) => {
                Vec::new()
            }
        };
        let rows: Vec<(&str, CrdtUnitWrite<'_>)> = match &write {
            DetachWrite::Unchanged => Vec::new(),
            DetachWrite::DeleteRow => vec![(id, CrdtUnitWrite::Delete)],
            DetachWrite::RemoveFields(fields) => vec![(id, CrdtUnitWrite::RemoveFields(fields))],
            DetachWrite::Retag(_) => vec![(id, CrdtUnitWrite::SetFields(&retag))],
        };
        self.history
            .attach(&mut crdt, &self.collection, &rows, true)?;
        Ok(existed)
    }

    /// Commit the staged rows with `changes` and the outbound entries in one batch.
    ///
    /// No `changes` leaves the vector index untouched, for an index that was never configured.
    pub(crate) async fn commit<S: StorageEngine>(
        mut self,
        engine: &LiteQueryEngine<S>,
        changes: Vec<VectorChange<'_>>,
        #[cfg(not(target_arch = "wasm32"))] outbound: Vec<PendingVectorOperation>,
    ) -> Result<(), LiteError> {
        // A bitemporal collection versions at the history ordinal.
        // Any other collection still gives its vector spans a fresh system time.
        let ordinal = if self.history.keeps_history() {
            self.history.ordinal()
        } else {
            next_system_ordinal(self.history.ordinal_admission())
        };
        let vector = if changes.is_empty() {
            None
        } else {
            let mutations = changes
                .into_iter()
                .map(|change| match change {
                    VectorChange::Upsert { id, vector } => VectorSourceMutation::Upsert {
                        document_id: id.to_owned(),
                        vector: vector.to_vec(),
                        ordinal,
                    },
                    VectorChange::Delete { id } => VectorSourceMutation::Delete {
                        document_id: id.to_owned(),
                        ordinal,
                    },
                })
                .collect();
            let primary = engine
                .vector_state
                .per_index_config
                .lock_or_recover()
                .get(&self.key)
                .cloned();
            Some(
                PreparedVectorSource::prepare(
                    Arc::clone(&engine.vector_state),
                    self.lease,
                    self.key.clone(),
                    mutations,
                    primary,
                )
                .await?,
            )
        };
        let collections = [self.collection.as_str()];
        let Some(mut source) = self.history.prepare_many(engine, &collections).await? else {
            return Err(LiteError::Corrupted {
                detail: format!(
                    "vector write to '{}' lost its native candidate",
                    self.collection
                ),
            });
        };
        #[cfg(not(target_arch = "wasm32"))]
        if !outbound.is_empty()
            && let Some(queue) = &engine.vector_outbound
        {
            let batch = queue.prepare_entries(outbound).await?;
            source
                .native_queues
                .push(crate::storage::prepared_outbound::PreparedOutboundBatch::Vector(batch));
        }
        match vector {
            Some(mut vector) => {
                source.writes.extend(vector.take_writes());
                source.retained_guards.push(Box::new(vector.retain_lease()));
                source.with_publication(vector).execute().await
            }
            None => source.execute().await,
        }
    }
}

/// The outbound entry of one vector insert, unstamped until queue admission.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn outbound_insert(
    collection: &str,
    id: &str,
    vector: &[f32],
    field_name: &str,
) -> PendingVectorOperation {
    PendingVectorOperation::Insert {
        key: Vec::new(),
        entry: PendingVectorInsert {
            batch_id: 0,
            collection: collection.into(),
            id: id.into(),
            vector: vector.to_vec(),
            dim: vector.len(),
            field_name: field_name.into(),
            seq: 0,
        },
    }
}

/// The outbound entry of one vector delete, unstamped until queue admission.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn outbound_delete(
    collection: &str,
    id: &str,
    field_name: &str,
) -> PendingVectorOperation {
    PendingVectorOperation::Delete {
        key: Vec::new(),
        entry: PendingVectorDelete {
            batch_id: 0,
            collection: collection.into(),
            id: id.into(),
            field_name: field_name.into(),
            seq: 0,
        },
    }
}
