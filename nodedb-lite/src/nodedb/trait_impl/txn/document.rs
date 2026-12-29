// SPDX-License-Identifier: Apache-2.0

//! Document calls inside a transaction block.
//!
//! Each staged call makes the row changes its single-call form makes, into
//! the block's native candidate. The block's COMMIT publishes them with
//! every other write of the block in one storage batch.

#[cfg(feature = "vector")]
use loro::LoroValue;
#[cfg(feature = "vector")]
use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_types::document::Document;
#[cfg(feature = "vector")]
use nodedb_types::error::NodeDbError;
use nodedb_types::error::NodeDbResult;

use crate::engine::crdt::engine::CrdtUnitWrite;
#[cfg(feature = "vector")]
use crate::engine::vector::VectorIndexKey;
#[cfg(feature = "vector")]
use crate::engine::vector::prepared_source::VectorSourceMutation;
#[cfg(feature = "vector")]
use crate::engine::vector::resident::check_insert_widths;
#[cfg(feature = "vector")]
use crate::engine::vector::row::EMBEDDING_DIM_FIELD;
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::{loro_fields, loro_value_to_document};
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::physical_visitor::vector_direct::metadata::RowMetadata;
use crate::query::txn::block::{BlockState, TxnBlock};
#[cfg(feature = "vector")]
use crate::query::txn::vector::StagedVectors;
#[cfg(all(not(target_arch = "wasm32"), feature = "vector"))]
use crate::query::vector_source::outbound_insert;
use crate::storage::engine::StorageEngine;

use super::super::document_cas::{apply_next_cas_version, extract_cas_version, strip_cas_version};
use super::scoped::BlockCall;

/// One staged document put, with an optional embedding.
pub(super) struct StagedPut<'a> {
    pub(super) doc_collection: &'a str,
    pub(super) doc: Document,
    /// The collection whose base vector index takes `embedding`.
    pub(super) vector_collection: &'a str,
    /// The row the embedding attaches to.
    pub(super) id: &'a str,
    /// Empty stages the document alone.
    pub(super) embedding: &'a [f32],
}

/// The native candidate of `state`, which every write of the block begins.
pub(super) fn history<'s>(
    state: &'s mut BlockState,
    collection: &str,
) -> Result<&'s mut HistoryWrite, LiteError> {
    state.history.as_mut().ok_or_else(|| LiteError::Corrupted {
        detail: format!("a staged call on '{collection}' found its block without a candidate"),
    })
}

/// The vector-primary config of `collection`, which a staged vector of the
/// collection carries to COMMIT. `None` for any other collection.
#[cfg(feature = "vector")]
pub(super) async fn primary_config<S: StorageEngine>(
    db: &NodeDbLite<S>,
    key: &VectorIndexKey,
) -> Result<Option<VectorPrimaryConfig>, LiteError> {
    Ok(
        RowMetadata::read(&db.query_engine, key.collection(), key.field())
            .await?
            .primary,
    )
}

/// The staged vectors of index `key` in `vectors`, created with the
/// collection's vector-primary config `primary`.
#[cfg(feature = "vector")]
pub(super) fn staged_index<'v>(
    vectors: &'v mut std::collections::BTreeMap<VectorIndexKey, StagedVectors>,
    key: &VectorIndexKey,
    primary: Option<VectorPrimaryConfig>,
) -> &'v mut StagedVectors {
    vectors.entry(key.clone()).or_insert_with(|| {
        let mut staged = StagedVectors::new(key.collection(), key.field());
        staged.primary = primary;
        staged
    })
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// [`NodeDb::document_get`](nodedb_client::NodeDb::document_get) inside
    /// `block`: a row the block wrote reads its staged image.
    pub(super) async fn staged_document_get(
        &self,
        block: &TxnBlock,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<Option<Document>> {
        match block.touched(collection, id)? {
            Some(Some(row)) => {
                let mut doc = loro_value_to_document(id, &row)?;
                strip_cas_version(&mut doc);
                Ok(Some(doc))
            }
            Some(None) => Ok(None),
            None => self.document_get_impl(collection, id).await,
        }
    }

    /// [`NodeDb::document_put_with_vector`](nodedb_client::NodeDb::document_put_with_vector)
    /// inside the block of `call`. An empty embedding stages the document alone.
    pub(super) async fn staged_document_put(
        &self,
        call: &BlockCall,
        put: StagedPut<'_>,
    ) -> NodeDbResult<()> {
        let StagedPut {
            doc_collection,
            doc,
            vector_collection,
            id,
            embedding,
        } = put;
        let with_vector = !embedding.is_empty();
        self.check_document_put_pressure(with_vector, "document put")?;
        let engine = &self.query_engine;
        #[cfg(feature = "vector")]
        let vector_key = VectorIndexKey::new(vector_collection, "");
        let (doc_id, mut fields) =
            crate::query::document_ops::unit::resolve_owned_document_identity(
                &*self.storage,
                doc_collection,
                doc,
            )
            .await?;
        let current_version = match call.block.touched(doc_collection, &doc_id)? {
            Some(Some(row)) => {
                let mut staged_doc = loro_value_to_document(&doc_id, &row)?;
                extract_cas_version(&mut staged_doc)
            }
            Some(None) => 0,
            None => {
                self.read_current_cas_version(doc_collection, &doc_id)
                    .await?
            }
        };
        apply_next_cas_version(&mut fields, current_version);
        let (prepared, inferred) = engine.prepare_document(doc_collection, fields).await?;
        let doc_fields = loro_fields(&prepared)?;
        #[cfg(feature = "vector")]
        let vector_fields = {
            let dim = i64::try_from(embedding.len()).map_err(|_| {
                NodeDbError::bad_request(format!(
                    "embedding width {} exceeds i64; reduce the vector dimension",
                    embedding.len()
                ))
            })?;
            [(EMBEDDING_DIM_FIELD, LoroValue::I64(dim))]
        };
        let sync_doc = self.should_sync_doc(doc_collection, prepared.fields());
        #[cfg(feature = "vector")]
        let primary = if with_vector {
            check_insert_widths(&self.vector_state, &vector_key, [embedding.len()]).await?;
            primary_config(self, &vector_key).await?
        } else {
            None
        };
        #[cfg(not(feature = "vector"))]
        let _ = embedding;
        let mut state = call.block.state()?;
        state.begin_write(engine, call.permit()?).await?;
        #[cfg(feature = "vector")]
        if with_vector {
            state.hold_vector_lease(engine).await;
        }
        let history = history(&mut state, doc_collection)?;
        history.join(engine, doc_collection).await?;
        if with_vector && vector_collection != doc_collection {
            history.join(engine, vector_collection).await?;
        }
        {
            let mut crdt = self.crdt.lock_or_recover();
            history.apply_with_sync(
                &mut crdt,
                doc_collection,
                &[(doc_id.as_str(), CrdtUnitWrite::Upsert(&doc_fields))],
                sync_doc,
            )?;
            #[cfg(feature = "vector")]
            if with_vector {
                let rows = [(id, CrdtUnitWrite::SetFields(&vector_fields))];
                // The document write revives its own row. A vector merge
                // onto another row leaves a deleted row deleted.
                if vector_collection == doc_collection && id == doc_id {
                    history.apply_with_sync(&mut crdt, vector_collection, &rows, sync_doc)?;
                } else {
                    history.attach(&mut crdt, vector_collection, &rows, sync_doc)?;
                }
            }
            #[cfg(not(feature = "vector"))]
            let _ = id;
        }
        let keeps_history = history.keeps_history_of(doc_collection);
        let ordinal = history.ordinal();
        // The put replaces the whole document, so the row is valid for all time.
        state
            .valid_times
            .entry(doc_collection.to_owned())
            .or_insert_with(|| RowValidTimes::new(doc_collection, keeps_history))
            .all_time(&doc_id);
        #[cfg(feature = "vector")]
        if with_vector {
            let staged = staged_index(&mut state.vectors, &vector_key, primary);
            staged.mutations.push(VectorSourceMutation::Upsert {
                document_id: id.to_owned(),
                vector: embedding.to_vec(),
                ordinal,
            });
            #[cfg(not(target_arch = "wasm32"))]
            if sync_doc {
                staged
                    .pending
                    .push(outbound_insert(vector_collection, id, embedding, ""));
            }
        }
        #[cfg(not(feature = "vector"))]
        let _ = ordinal;
        if !inferred.is_empty() {
            state
                .inferred_fields
                .entry(doc_collection.to_owned())
                .or_default()
                .extend(inferred);
        }
        Ok(())
    }

    /// [`NodeDb::document_delete`](nodedb_client::NodeDb::document_delete)
    /// inside the block of `call`.
    pub(super) async fn staged_document_delete(
        &self,
        call: &BlockCall,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<()> {
        let engine = &self.query_engine;
        let mut state = call.block.state()?;
        state.begin_write(engine, call.permit()?).await?;
        let history = history(&mut state, collection)?;
        history.join(engine, collection).await?;
        {
            let mut crdt = self.crdt.lock_or_recover();
            let stored = match history.touched_document(collection, id) {
                Some(row) => row,
                None => crdt.read_document(collection, id),
            };
            let sync = match stored {
                Some(stored) => {
                    self.should_sync_doc(collection, &loro_value_to_document(id, &stored)?.fields)
                }
                None => true,
            };
            history.apply_with_sync(&mut crdt, collection, &[(id, CrdtUnitWrite::Delete)], sync)?;
        }
        let keeps_history = history.keeps_history_of(collection);
        state
            .valid_times
            .entry(collection.to_owned())
            .or_insert_with(|| RowValidTimes::new(collection, keeps_history))
            .end(id);
        Ok(())
    }
}
