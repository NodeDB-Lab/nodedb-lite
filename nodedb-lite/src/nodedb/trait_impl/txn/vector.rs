// SPDX-License-Identifier: Apache-2.0

//! Vector calls inside a transaction block.
//!
//! An attach or detach makes the row change its single-call form makes,
//! into the block's native candidate. Its vector change and outbound entry
//! stage with the block's other vector changes of the index. The block's
//! COMMIT prepares them under the block's vector lease, in its one batch.

use loro::LoroValue;
use nodedb_types::document::Document;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::crdt::CrdtField;
use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::vector::VectorIndexKey;
use crate::engine::vector::id_map::AttachedVectors;
use crate::engine::vector::prepared_source::VectorSourceMutation;
use crate::engine::vector::resident::check_insert_widths;
use crate::engine::vector::row::{
    DetachWrite, EMBEDDING_DIM_FIELD, VECTOR_FIELD_TAG, VectorSlot, detach_write, is_vector_primary,
};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::loro_fields;
use crate::query::document_ops::field_rules::PreparedFields;
use crate::query::txn::block::BlockState;
#[cfg(not(target_arch = "wasm32"))]
use crate::query::vector_source::{outbound_delete, outbound_insert};
use crate::runtime::next_system_ordinal;
use crate::storage::engine::StorageEngine;

use super::document::{history, primary_config, staged_index};
use super::scoped::BlockCall;

/// One staged vector attach.
pub(super) struct StagedAttach<'a> {
    pub(super) collection: &'a str,
    /// Empty names the base vector.
    pub(super) field_name: &'a str,
    /// The row records `field_name` in `__field`.
    pub(super) tagged: bool,
    pub(super) id: &'a str,
    pub(super) embedding: &'a [f32],
    pub(super) metadata: Option<Document>,
}

/// The ordinal a vector change of `collection` takes: the block's history
/// ordinal on a bitemporal collection, else a fresh system time drawn under
/// the block's admission.
fn change_ordinal(state: &BlockState, collection: &str) -> Result<i64, LiteError> {
    let admission = state.ordinal_admission()?;
    Ok(match &state.history {
        Some(history) if history.keeps_history_of(collection) => history.ordinal(),
        Some(_) | None => next_system_ordinal(admission),
    })
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// [`NodeDb::vector_insert`](nodedb_client::NodeDb::vector_insert) and
    /// `vector_insert_field` inside the block of `call`.
    pub(super) async fn staged_vector_attach(
        &self,
        call: &BlockCall,
        attach: StagedAttach<'_>,
    ) -> NodeDbResult<()> {
        let StagedAttach {
            collection,
            field_name,
            tagged,
            id,
            embedding,
            metadata,
        } = attach;
        if self.governor.worst_engine_pressure() == nodedb_mem::PressureLevel::Emergency {
            return Err(NodeDbError::from(LiteError::Backpressure {
                detail: "vector insert rejected: memory governor is at Emergency pressure".into(),
            }));
        }
        let engine = &self.query_engine;
        let index_key = VectorIndexKey::new(collection, field_name);
        // A vector of another width than the collection's index is refused
        // before any write.
        check_insert_widths(&self.vector_state, &index_key, [embedding.len()]).await?;
        let primary = primary_config(self, &index_key).await?;
        // Vector metadata merges onto the row as a vector sidecar.
        let metadata = metadata.map(|meta| PreparedFields::derived(meta.fields));
        let metadata_fields = match &metadata {
            Some(meta) => loro_fields(meta)?,
            None => Vec::new(),
        };
        let dim = i64::try_from(embedding.len()).map_err(|_| {
            NodeDbError::bad_request(format!(
                "embedding width {} exceeds i64; reduce the vector dimension",
                embedding.len()
            ))
        })?;
        let mut fields: Vec<CrdtField<'_>> = vec![(EMBEDDING_DIM_FIELD, LoroValue::I64(dim))];
        if tagged {
            fields.push((VECTOR_FIELD_TAG, LoroValue::String(field_name.into())));
        }
        fields.extend(metadata_fields);
        let mut state = call.block.state()?;
        state.begin_write(engine, call.permit()?).await?;
        state.hold_vector_lease(engine).await;
        let history = history(&mut state, collection)?;
        history.join(engine, collection).await?;
        {
            // A merge: the vector attaches to the row and keeps its fields.
            let mut crdt = self.crdt.lock_or_recover();
            history.attach(
                &mut crdt,
                collection,
                &[(id, CrdtUnitWrite::SetFields(&fields))],
                true,
            )?;
        }
        let ordinal = change_ordinal(&state, collection)?;
        let staged = staged_index(&mut state.vectors, &index_key, primary);
        staged.mutations.push(VectorSourceMutation::Upsert {
            document_id: id.to_owned(),
            vector: embedding.to_vec(),
            ordinal,
        });
        #[cfg(not(target_arch = "wasm32"))]
        staged
            .pending
            .push(outbound_insert(collection, id, embedding, field_name));
        Ok(())
    }

    /// [`NodeDb::vector_delete`](nodedb_client::NodeDb::vector_delete) and
    /// `vector_delete_field` inside the block of `call`.
    ///
    /// The vectors still attached to the row are its live ones with the
    /// block's own vector changes of the collection on them.
    pub(super) async fn staged_vector_detach(
        &self,
        call: &BlockCall,
        collection: &str,
        field_name: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        let engine = &self.query_engine;
        let index_key = VectorIndexKey::new(collection, field_name);
        let slot = if field_name.is_empty() {
            VectorSlot::Base
        } else {
            VectorSlot::Named(field_name)
        };
        let vector_primary = is_vector_primary(&*self.storage, collection).await?;
        let primary = primary_config(self, &index_key).await?;
        let stored_config = crate::engine::vector::prepared_source::index_configured(
            &self.vector_state,
            &index_key,
        )
        .await?;
        let mut state = call.block.state()?;
        state.begin_write(engine, call.permit()?).await?;
        state.hold_vector_lease(engine).await;
        let mut remaining = self
            .vector_state
            .vector_id_map
            .lock_or_recover()
            .attached_vectors(collection, id);
        apply_staged_attachments(&state, collection, id, &mut remaining);
        // An index the block itself configured holds the staged vector.
        let configured = stored_config
            || state
                .vectors
                .get(&index_key)
                .is_some_and(|staged| !staged.mutations.is_empty());
        match slot {
            VectorSlot::Base => remaining.base = false,
            VectorSlot::Named(field) => remaining.named.retain(|named| named.as_str() != field),
        }
        let history = history(&mut state, collection)?;
        history.join(engine, collection).await?;
        {
            let mut crdt = self.crdt.lock_or_recover();
            let row = match history.touched_document(collection, id) {
                Some(row) => row,
                None => crdt.read(collection, id),
            };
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
                DetachWrite::RemoveFields(fields) => {
                    vec![(id, CrdtUnitWrite::RemoveFields(fields))]
                }
                DetachWrite::Retag(_) => vec![(id, CrdtUnitWrite::SetFields(&retag))],
            };
            history.attach(&mut crdt, collection, &rows, true)?;
        }
        let ordinal = change_ordinal(&state, collection)?;
        let staged = staged_index(&mut state.vectors, &index_key, primary);
        if configured {
            staged.mutations.push(VectorSourceMutation::Delete {
                document_id: id.to_owned(),
                ordinal,
            });
        }
        #[cfg(not(target_arch = "wasm32"))]
        staged
            .pending
            .push(outbound_delete(collection, id, field_name));
        Ok(())
    }
}

/// `remaining`, the live vectors of row `id`, with the block's own vector
/// changes of `collection` on them.
fn apply_staged_attachments(
    state: &BlockState,
    collection: &str,
    id: &str,
    remaining: &mut AttachedVectors,
) {
    for (key, staged) in &state.vectors {
        if key.collection() != collection {
            continue;
        }
        let Some(vector) = staged.finals().remove(id) else {
            continue;
        };
        let field = key.field();
        match (field.is_empty(), vector.is_some()) {
            (true, attached) => remaining.base = attached,
            (false, true) => {
                if !remaining.named.iter().any(|named| named == field) {
                    remaining.named.push(field.to_owned());
                    remaining.named.sort();
                }
            }
            (false, false) => remaining.named.retain(|named| named != field),
        }
    }
}
