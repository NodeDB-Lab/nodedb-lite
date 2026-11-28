// SPDX-License-Identifier: Apache-2.0

//! Text-index upkeep for SQL writes.
//!
//! Prepared sources stage text changes and build sparse candidates before storage.
//! Schemaless sources also prepare document indexes here.
//! Strict scalar indexes stay with their strict source candidate.

use nodedb_types::value::Value;

#[cfg(not(target_arch = "wasm32"))]
use crate::engine::fts::maintain::FtsOutbound;
use crate::engine::fts::manager::TextStamp;
use crate::engine::index_integration::{
    GeohashRow, deindex_row_text, index_geohash, index_row_text,
};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;

#[path = "text_index_columnar.rs"]
mod columnar;
#[path = "text_index_hydration.rs"]
mod hydration;
pub(crate) use columnar::prepare_columnar_derived_publication;
pub(crate) use hydration::{
    NativeRow, hydrate_native_text_hits, native_index_fields, native_rows, native_text_allowed_ids,
    publish_native_ids,
};

pub(crate) struct PreparedDerivedPublication<S: StorageEngine> {
    fts: std::sync::Arc<crate::engine::fts::FtsState>,
    indexes: std::sync::Arc<crate::index::IndexCatalog>,
    text: Option<crate::engine::fts::manager::PreparedCollectionMutation>,
    document: Option<crate::index::prepared::PreparedDocumentIndexes>,
    sparse_state: std::sync::Arc<crate::engine::sparse_vector::SparseVectorState>,
    sparse: crate::engine::sparse_vector::prepared::PreparedSparseDocuments,
    #[cfg(not(target_arch = "wasm32"))]
    outbound: Option<crate::sync::outbound::fts::PreparedFtsEntries<S>>,
    #[cfg(target_arch = "wasm32")]
    storage_type: std::marker::PhantomData<S>,
    writes: Vec<crate::storage::engine::WriteOp>,
}

impl<S: StorageEngine> PreparedDerivedPublication<S> {
    pub(crate) fn take_writes(&mut self) -> Vec<crate::storage::engine::WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// Commit `writes` after this publication's own writes in the batch.
    pub(crate) fn append_writes(&mut self, writes: Vec<crate::storage::engine::WriteOp>) {
        self.writes.extend(writes);
    }

    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn take_outbound(
        &mut self,
    ) -> Option<crate::sync::outbound::fts::PreparedFtsEntries<S>> {
        self.outbound.take()
    }

    /// Stage work that stays invisible until [`Self::expose`]. The reader gate is free.
    pub(crate) fn apply(&mut self, _commit: CommitId) {}

    /// Publish the derived state of a committed batch.
    ///
    /// The storage reader gate is held for write. A failed text publication logs after the gate.
    pub(crate) fn expose(self, _commit: CommitId) -> PublishNotes {
        use crate::nodedb::lock_ext::LockExt;

        let mut notes = PublishNotes::new();

        if let Some(document) = self.document {
            self.indexes.publish_document_changes(document);
        }
        self.sparse_state
            .manager
            .lock_or_recover()
            .publish_document_changes(self.sparse);
        if let Some(text) = self.text {
            let published = self
                .fts
                .manager
                .lock_or_recover()
                .publish_collection_documents(text);
            // The committed rows stay the truth. The collection refuses text reads,
            // and the checkpoint stays incomplete, so the next open rebuilds it.
            if let Err(error) = published {
                self.fts.distrust_checkpoint();
                notes.after_gate(move || {
                    tracing::error!(
                        %error,
                        "text publication failed after commit; reopen rebuilds the collection's text from stored rows"
                    );
                });
            }
        }
        notes
    }
}

/// Hold source admission, the collection lease, and `durable_ddl` through publication.
pub(crate) async fn prepare_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
    read_current: impl Fn(&str) -> Result<Option<Value>, LiteError>,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    let document = engine.indexes.prepare_document_changes(
        collection,
        rows,
        stamp.keep_history,
        read_current,
    )?;
    prepare_collection_publication(
        engine,
        collection,
        rows,
        stamp,
        sync_enabled,
        Some(document),
    )
    .await
}

/// [`prepare_derived_publication`] for rows Origin already judged.
///
/// Secondary, unique and sparse-vector entries follow the merged rows, and no
/// unique refusal runs.
pub(crate) async fn prepare_authoritative_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    let document =
        engine
            .indexes
            .prepare_authoritative_document_changes(collection, rows, stamp.keep_history);
    prepare_collection_publication(
        engine,
        collection,
        rows,
        stamp,
        sync_enabled,
        Some(document),
    )
    .await
}

/// Prepare strict source overlays while its scalar candidate owns strict indexes.
pub(crate) async fn prepare_strict_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    prepare_collection_publication(engine, collection, rows, stamp, sync_enabled, None).await
}

async fn prepare_collection_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
    mut document: Option<crate::index::prepared::PreparedDocumentIndexes>,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    use crate::nodedb::lock_ext::LockExt;

    #[cfg(target_arch = "wasm32")]
    let _ = sync_enabled;

    let mut writes = document
        .as_mut()
        .map(crate::index::prepared::PreparedDocumentIndexes::take_writes)
        .unwrap_or_default();
    let mut sparse = engine
        .sparse_state
        .manager
        .lock_or_recover()
        .prepare_document_changes(collection, rows)?;
    writes.extend(sparse.take_writes());
    let text = if crate::nodedb::collection::is_reserved_collection(collection) {
        None
    } else {
        Some(
            engine
                .fts_state
                .manager
                .lock_or_recover()
                .prepare_collection_documents(collection, rows, stamp)?,
        )
    };
    #[cfg(not(target_arch = "wasm32"))]
    let outbound =
        if let (true, Some(queue), Some((_, entries))) = (sync_enabled, outbound(engine), &text) {
            Some(queue.prepare_document_entries(collection, entries).await?)
        } else {
            None
        };
    writes.push(crate::engine::fts::checkpoint::checkpoint_incomplete_op()?);
    Ok(PreparedDerivedPublication {
        fts: std::sync::Arc::clone(&engine.fts_state),
        indexes: std::sync::Arc::clone(&engine.indexes),
        text: text.map(|(candidate, _)| candidate),
        document,
        sparse_state: std::sync::Arc::clone(&engine.sparse_state),
        sparse,
        #[cfg(not(target_arch = "wasm32"))]
        outbound,
        #[cfg(target_arch = "wasm32")]
        storage_type: std::marker::PhantomData,
        writes,
    })
}

/// The queue a SQL write's text is staged on for Origin, like the CRDT delta
/// the same write produces.
#[cfg(not(target_arch = "wasm32"))]
fn outbound<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> Option<&FtsOutbound<S>> {
    engine.fts_outbound.as_deref()
}

/// Index strict rows a SQL insert wrote, given their values in schema order,
/// as a write at `stamp`.
pub(crate) fn index_strict_rows<'a, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: impl IntoIterator<Item = &'a [Value]>,
    stamp: TextStamp,
) -> Result<(), LiteError> {
    let Some(schema) = engine.strict.schema(collection) else {
        return Ok(());
    };
    if schema.bitemporal {
        return Ok(());
    }
    for values in rows {
        index_row_text(
            collection,
            &engine.strict.storage_id_for_row(collection, values)?,
            &schema.columns,
            values,
            &engine.fts_state.manager,
            stamp,
        )?;
    }
    Ok(())
}

/// Index columnar rows a SQL write stored, given their values in schema
/// order: text columns per field and whole, and a spatial profile's geohash.
/// The text writes run at `stamp`.
pub(crate) fn index_columnar_rows<'a, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: impl IntoIterator<Item = &'a [Value]>,
    stamp: TextStamp,
) -> Result<(), LiteError> {
    let Some(schema) = engine.columnar.schema(collection)? else {
        return Ok(());
    };
    let profile = engine.columnar.profile(collection)?;
    let crs = engine.crs_context();
    for values in rows {
        let id = engine.columnar.storage_id_for_row(collection, values)?;
        index_row_text(
            collection,
            &id,
            &schema.columns,
            values,
            &engine.fts_state.manager,
            stamp,
        )?;
        index_geohash(
            GeohashRow {
                collection,
                row_id: &id,
                schema: &schema,
                profile: profile.as_ref(),
                values,
            },
            &engine.fts_state.manager,
            &crs,
            stamp,
        )?;
    }
    Ok(())
}

/// Remove the text entries of columnar rows a SQL delete removed, as a
/// write at `stamp`.
pub(crate) fn remove_columnar_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    pks: &[Value],
    stamp: TextStamp,
) -> Result<(), LiteError> {
    for pk in pks {
        let components = match pk {
            Value::Array(values) => values.as_slice(),
            value => std::slice::from_ref(value),
        };
        let id = engine.columnar.storage_id_for_key(collection, components)?;
        deindex_row_text(collection, &id, &engine.fts_state.manager, stamp)?;
    }
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "text_index_prepared_tests.rs"]
mod prepared_tests;
