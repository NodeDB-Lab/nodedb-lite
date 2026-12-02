// SPDX-License-Identifier: Apache-2.0
//! Write-path implementations for wired `VectorOp` variants.
//!
//! Each function corresponds to one variant routed here from `vector_op.rs`.
//! Each write commits its CRDT row change, its history on a bitemporal
//! collection, its vector source row and the index config in one storage
//! batch. The live graph takes the change after that batch commits.

use crate::engine::vector::VectorIndexKey;

use nodedb_types::Surrogate;
use nodedb_types::result::QueryResult;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::vector::prepared_source::index_configured;
use crate::engine::vector::resident::check_insert_widths;
use crate::engine::vector::row::{EMBEDDING_DIM_FIELD, VectorSlot, is_vector_primary};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::query::vector_source::{VectorChange, VectorSourceCommit};
use crate::storage::engine::StorageEngine;

use super::adapter::LitePhysicalFut;

/// Insert a vector into the HNSW index and merge its dimension into the CRDT
/// row with the same id, keeping the row's other fields. Re-inserting an id
/// replaces its vector.
pub(super) fn vector_insert<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    collection: String,
    embedding: Vec<f32>,
    field_name: String,
    doc_id: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    Box::pin(async move {
        let insert = VectorInsert {
            collection: &collection,
            field_name: &field_name,
            doc_id: &doc_id,
            embedding: &embedding,
        };
        match permit {
            Some(permit) => insert_admitted(engine, permit, insert).await,
            None => {
                let guard = engine.fts_state.admit_mutation().await?;
                let result = insert_admitted(engine, guard.permit(), insert).await;
                guard.finish(result)
            }
        }
    })
}

/// One SQL vector insert.
struct VectorInsert<'a> {
    collection: &'a str,
    field_name: &'a str,
    doc_id: &'a str,
    embedding: &'a [f32],
}

async fn insert_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    insert: VectorInsert<'_>,
) -> Result<QueryResult, LiteError> {
    let VectorInsert {
        collection,
        field_name,
        doc_id,
        embedding,
    } = insert;
    let index_key = VectorIndexKey::new(collection, field_name);
    // A vector of another width than the index, loaded back if it was
    // evicted, is refused before any write.
    check_insert_widths(&engine.vector_state, &index_key, [embedding.len()]).await?;
    let dim = i64::try_from(embedding.len()).map_err(|_| LiteError::BadRequest {
        detail: format!(
            "Insert: embedding width {} exceeds i64; reduce the vector dimension",
            embedding.len()
        ),
    })?;
    let fields = [(EMBEDDING_DIM_FIELD, loro::LoroValue::I64(dim))];
    let mut commit = VectorSourceCommit::begin(engine, permit, collection, index_key).await?;
    {
        let mut crdt = engine.crdt.lock_or_recover();
        commit
            .history()
            .attach(
                &mut crdt,
                collection,
                &[(doc_id, CrdtUnitWrite::SetFields(&fields))],
                true,
            )
            .map_err(|e| e.within("Insert: CRDT field merge"))?;
    }
    commit
        .commit(
            engine,
            vec![VectorChange::Upsert {
                id: doc_id,
                vector: embedding,
            }],
            #[cfg(not(target_arch = "wasm32"))]
            Vec::new(),
        )
        .await?;
    Ok(affected(1))
}

/// Delete a vector by internal node id and detach it from its CRDT row.
/// The whole row goes when the collection is vector-primary or no document
/// field remains.
pub(super) fn vector_delete_by_id<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    collection: String,
    vector_id: u32,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    Box::pin(async move {
        match permit {
            Some(permit) => delete_by_id_admitted(engine, permit, &collection, vector_id).await,
            None => {
                let guard = engine.fts_state.admit_mutation().await?;
                let result =
                    delete_by_id_admitted(engine, guard.permit(), &collection, vector_id).await;
                guard.finish(result)
            }
        }
    })
}

async fn delete_by_id_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    vector_id: u32,
) -> Result<QueryResult, LiteError> {
    let index_key = VectorIndexKey::new(collection, "");
    let doc_id = engine
        .vector_state
        .vector_id_map
        .lock_or_recover()
        .doc_id(&index_key, vector_id)
        .map(str::to_owned)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("Delete: vector_id {vector_id} not found in collection '{collection}'"),
        })?;
    detach(engine, permit, collection, "", &doc_id, "Delete").await?;
    Ok(affected(1))
}

/// Delete a vector by surrogate: tombstone its live node and detach it from
/// its payload row, as a delete by id does. Reports 1 when a row or node
/// existed, else 0. A missing surrogate reports 0.
pub(super) fn vector_delete_by_surrogate<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    collection: String,
    surrogate: Option<Surrogate>,
    field_name: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    let Some(surrogate) = surrogate else {
        return Box::pin(async move { Ok(affected(0)) });
    };
    let doc_id = surrogate.to_string();
    Box::pin(async move {
        let op_name = "DeleteBySurrogate";
        let existed = match permit {
            Some(permit) => {
                detach(engine, permit, &collection, &field_name, &doc_id, op_name).await
            }
            None => {
                let guard = engine.fts_state.admit_mutation().await?;
                let result = detach(
                    engine,
                    guard.permit(),
                    &collection,
                    &field_name,
                    &doc_id,
                    op_name,
                )
                .await;
                guard.finish(result)
            }
        }?;
        Ok(affected(u64::from(existed)))
    })
}

/// Commit the removal of `doc_id`'s vector in `field_name`'s index and its row detach.
///
/// Returns whether the vector's node or its row existed.
async fn detach<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    field_name: &str,
    doc_id: &str,
    op_name: &str,
) -> Result<bool, LiteError> {
    let index_key = VectorIndexKey::new(collection, field_name);
    let slot = if field_name.is_empty() {
        VectorSlot::Base
    } else {
        VectorSlot::Named(field_name)
    };
    let vector_primary = is_vector_primary(&*engine.storage, collection).await?;
    let configured = index_configured(&engine.vector_state, &index_key).await?;
    let had_node = engine
        .vector_state
        .vector_id_map
        .lock_or_recover()
        .node(&index_key, doc_id)
        .is_some();
    let mut commit = VectorSourceCommit::begin(engine, permit, collection, index_key).await?;
    let had_row = commit
        .stage_detach(engine, doc_id, slot, vector_primary)
        .map_err(|e| e.within(&format!("{op_name}: CRDT detach")))?;
    let changes = if configured {
        vec![VectorChange::Delete { id: doc_id }]
    } else {
        Vec::new()
    };
    commit
        .commit(
            engine,
            changes,
            #[cfg(not(target_arch = "wasm32"))]
            Vec::new(),
        )
        .await?;
    Ok(had_node || had_row)
}

fn affected(rows: u64) -> QueryResult {
    QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: rows,
        command: None,
    }
}
