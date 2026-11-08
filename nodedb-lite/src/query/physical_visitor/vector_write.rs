// SPDX-License-Identifier: Apache-2.0
//! Write-path and config-path implementations for wired `VectorOp` variants.
//!
//! Each function corresponds to one variant routed here from `vector_op.rs`.
//! Every index access goes through `engine::vector::resident`, which loads an
//! evicted index back first.

use crate::engine::vector::VectorIndexKey;
use std::sync::Arc;

use nodedb_types::Surrogate;
use nodedb_types::result::QueryResult;

use crate::engine::vector::nodes::{encode_sidecar, upsert_node};
use crate::engine::vector::resident::check_insert_widths;
use crate::engine::vector::row::{
    EMBEDDING_DIM_FIELD, VectorSlot, detach_vector_row, is_vector_primary,
};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::adapter::LitePhysicalFut;

/// Insert a vector into the HNSW index and merge its dimension into the CRDT
/// row with the same id, keeping the row's other fields. Re-inserting an id
/// replaces its vector.
pub(super) fn vector_insert<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: String,
    embedding: Vec<f32>,
    field_name: String,
    doc_id: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    let vector_state = Arc::clone(&engine.vector_state);
    let crdt = Arc::clone(&engine.crdt);
    Box::pin(async move {
        let guard = if permit.is_none() {
            Some(engine.fts_state.admit_mutation().await?)
        } else {
            None
        };
        let result = async {
            let index_key = VectorIndexKey::new(&collection, &field_name);
            // A vector of another width than the index, loaded back if it was
            // evicted, is refused before its durable row is written.
            check_insert_widths(&vector_state, &index_key, [embedding.len()]).await?;
            // Durable row first: it is the source of truth that both the in-memory
            // index and the pagedb segment are derived from, so it must never be the
            // copy missing after a crash — and a flush that finds no durable row for
            // a collection writes no segment for it at all.
            if !embedding.is_empty() {
                let config = crate::engine::vector::durable::config_for_write(
                    &vector_state,
                    &index_key,
                    embedding.len(),
                )
                .await?;
                let ops = [
                    config.put_op(&index_key)?,
                    crate::engine::vector::durable::put_op(&index_key, &doc_id, &embedding)?,
                ];
                vector_state
                    .storage
                    .batch_write(&ops)
                    .await
                    .map_err(|e| LiteError::Storage {
                        detail: format!("Insert: durable vector write failed: {e}"),
                    })?;
                config.publish(&vector_state, &index_key);
            }
            // Replaces the node `doc_id` held before, so the id stays one node.
            let internal_id = upsert_node(&vector_state, &index_key, &doc_id, &embedding).await?;
            encode_sidecar(&vector_state, &index_key, internal_id, &embedding).map_err(|e| {
                LiteError::BadRequest {
                    detail: format!("Insert: sidecar install failed: {e}"),
                }
            })?;
            {
                let mut crdt = crdt.lock_or_recover();
                crdt.set_fields(
                    &collection,
                    &doc_id,
                    &[(
                        EMBEDDING_DIM_FIELD,
                        loro::LoroValue::I64(embedding.len() as i64),
                    )],
                )
                .map_err(|e| e.within("Insert: CRDT field merge"))?;
            }
            Ok(QueryResult {
                columns: vec![],
                rows: vec![],
                rows_affected: 1,
                command: None,
            })
        }
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    })
}

/// Delete a vector by internal node id and detach it from its CRDT row.
/// The whole row goes when the collection is vector-primary or no document
/// field remains.
pub(super) fn vector_delete_by_id<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: String,
    vector_id: u32,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    let vector_state = Arc::clone(&engine.vector_state);
    let crdt = Arc::clone(&engine.crdt);
    Box::pin(async move {
        let guard = if permit.is_none() {
            Some(engine.fts_state.admit_mutation().await?)
        } else {
            None
        };
        let result = async {
            let index_key = VectorIndexKey::new(&collection, "");
            let doc_id = vector_state
                .vector_id_map
                .lock_or_recover()
                .doc_id(&index_key, vector_id)
                .map(str::to_owned)
                .ok_or_else(|| LiteError::BadRequest {
                    detail: format!(
                        "Delete: vector_id {vector_id} not found in collection '{collection}'"
                    ),
                })?;
            // Durable row first: left behind, it would bring the vector back on
            // the next rebuild.
            crate::engine::vector::durable::remove_with_config(&vector_state, &index_key, &doc_id)
                .await?;
            let remaining = vector_state
                .vector_id_map
                .lock_or_recover()
                .attached_vectors(&collection, &doc_id);
            let vector_primary = is_vector_primary(&*vector_state.storage, &collection).await?;
            {
                let mut crdt = crdt.lock_or_recover();
                detach_vector_row(
                    &mut crdt,
                    &collection,
                    &doc_id,
                    VectorSlot::Base,
                    &remaining,
                    vector_primary,
                )
                .map_err(|e| e.within("Delete: CRDT detach"))?;
            }
            Ok(QueryResult {
                columns: vec![],
                rows: vec![],
                rows_affected: 1,
                command: None,
            })
        }
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    })
}

/// Delete a vector by surrogate: tombstone its live node and detach it from
/// its payload row, as a delete by id does. Reports 1 when a row or node
/// existed, else 0. A missing surrogate reports 0.
pub(super) fn vector_delete_by_surrogate<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: String,
    surrogate: Option<Surrogate>,
    field_name: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    let Some(surrogate) = surrogate else {
        return Box::pin(async move {
            Ok(QueryResult {
                columns: vec![],
                rows: vec![],
                rows_affected: 0,
                command: None,
            })
        });
    };
    let doc_id = surrogate.to_string();
    let vector_state = Arc::clone(&engine.vector_state);
    let crdt = Arc::clone(&engine.crdt);
    Box::pin(async move {
        let guard = if permit.is_none() {
            Some(engine.fts_state.admit_mutation().await?)
        } else {
            None
        };
        let result = async {
            let index_key = VectorIndexKey::new(&collection, &field_name);
            let had_node = crate::engine::vector::durable::remove_with_config(
                &vector_state,
                &index_key,
                &doc_id,
            )
            .await?
            .is_some();
            let remaining = vector_state
                .vector_id_map
                .lock_or_recover()
                .attached_vectors(&collection, &doc_id);
            let slot = if field_name.is_empty() {
                VectorSlot::Base
            } else {
                VectorSlot::Named(&field_name)
            };
            let vector_primary = is_vector_primary(&*vector_state.storage, &collection).await?;
            let had_row = {
                let mut crdt = crdt.lock_or_recover();
                let had_row = crdt.exists(&collection, &doc_id);
                detach_vector_row(
                    &mut crdt,
                    &collection,
                    &doc_id,
                    slot,
                    &remaining,
                    vector_primary,
                )
                .map_err(|e| e.within("DeleteBySurrogate: CRDT detach"))?;
                had_row
            };
            Ok(QueryResult {
                columns: vec![],
                rows: vec![],
                rows_affected: u64::from(had_node || had_row),
                command: None,
            })
        }
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    })
}
