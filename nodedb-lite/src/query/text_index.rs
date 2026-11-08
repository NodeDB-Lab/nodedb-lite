// SPDX-License-Identifier: Apache-2.0

//! Text-index upkeep for SQL writes.
//!
//! Prepared schemaless writes build private text, sparse, and document-index candidates
//! here, then publish them after the source batch commits. Other callers use
//! `engine::fts::maintain` for schemaless text and `engine::index_integration`
//! for strict rows.

use nodedb_fts::UNVERSIONED;
use nodedb_types::value::Value;

use crate::engine::fts::maintain;
use crate::engine::fts::maintain::FtsOutbound;
use crate::engine::index_integration::{
    deindex_row_text, index_geohash, index_row_text, pk_row_id, row_id,
};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

pub(crate) struct PreparedDerivedPublication {
    fts: std::sync::Arc<crate::engine::fts::FtsState>,
    indexes: std::sync::Arc<crate::index::IndexCatalog>,
    text: Option<crate::engine::fts::manager::PreparedCollectionMutation>,
    document: crate::index::prepared::PreparedDocumentIndexes,
    sparse_state: std::sync::Arc<crate::engine::sparse_vector::SparseVectorState>,
    sparse: crate::engine::sparse_vector::prepared::PreparedSparseDocuments,
    #[cfg(not(target_arch = "wasm32"))]
    outbound: Option<crate::sync::outbound::fts::PreparedFtsEntries>,
    writes: Vec<crate::storage::engine::WriteOp>,
}

impl PreparedDerivedPublication {
    pub(crate) fn sparse_index_keys(&self) -> &[String] {
        self.sparse.index_keys()
    }

    pub(crate) fn take_writes(&mut self) -> Vec<crate::storage::engine::WriteOp> {
        std::mem::take(&mut self.writes)
    }

    pub(crate) fn publish(self) {
        use crate::nodedb::lock_ext::LockExt;

        self.indexes.publish_document_changes(self.document);
        self.sparse_state
            .manager
            .lock_or_recover()
            .publish_document_changes(self.sparse);
        if let Some(text) = self.text {
            self.fts
                .manager
                .lock_or_recover()
                .publish_collection_documents(text);
        }
        #[cfg(not(target_arch = "wasm32"))]
        if let Some(outbound) = self.outbound {
            outbound.publish();
        }
    }
}

/// Hold source admission, the collection lease, and `durable_ddl` through publication.
pub(crate) async fn prepare_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    ordinal: i64,
    sync_enabled: bool,
    read_current: impl Fn(&str) -> Option<Value>,
) -> Result<PreparedDerivedPublication, LiteError> {
    use crate::nodedb::lock_ext::LockExt;

    #[cfg(target_arch = "wasm32")]
    let _ = sync_enabled;

    let mut document = engine
        .indexes
        .prepare_document_changes(collection, rows, read_current)?;
    let mut writes = document.take_writes();
    let mut sparse = engine
        .sparse_state
        .manager
        .lock_or_recover()
        .prepare_document_changes(collection, rows)?;
    writes.extend(sparse.take_writes());
    let text = if collection.starts_with("__") {
        None
    } else {
        Some(
            engine
                .fts_state
                .manager
                .lock_or_recover()
                .prepare_collection_documents(collection, rows, ordinal)?,
        )
    };
    #[cfg(not(target_arch = "wasm32"))]
    let outbound =
        if let (true, Some(queue), Some((_, entries))) = (sync_enabled, outbound(engine), &text) {
            let mut prepared = queue.prepare_document_entries(collection, entries).await?;
            writes.extend(prepared.take_writes());
            Some(prepared)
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
        writes,
    })
}

/// The queue a SQL write's text is staged on for Origin, like the CRDT delta
/// the same write produces.
fn outbound<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> Option<&FtsOutbound<S>> {
    #[cfg(not(target_arch = "wasm32"))]
    {
        engine.fts_outbound.as_deref()
    }
    #[cfg(target_arch = "wasm32")]
    {
        let _ = engine;
        None
    }
}

/// Bring the text entries of SQL-written schemaless documents in line with
/// their current CRDT state: a document that exists is re-indexed, one that
/// does not is removed.
pub(crate) fn reindex_documents<'a, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    doc_ids: impl IntoIterator<Item = &'a str>,
) -> Result<(), LiteError> {
    reindex_documents_at(engine, collection, doc_ids, UNVERSIONED)
}

/// [`reindex_documents`] for a write whose document versions the history
/// stores at system-time ordinal `ordinal`. Each replaced text ends there,
/// so a text search at an earlier cut still finds it.
pub(crate) fn reindex_documents_at<'a, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    doc_ids: impl IntoIterator<Item = &'a str>,
    ordinal: i64,
) -> Result<(), LiteError> {
    maintain::reindex_crdt_documents(
        &engine.fts_state,
        &engine.crdt,
        outbound(engine),
        collection,
        doc_ids,
        ordinal,
    )
}

/// Index strict rows a SQL insert wrote, given their values in schema order.
pub(crate) fn index_strict_rows<'a, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: impl IntoIterator<Item = &'a [Value]>,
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
            &row_id(&schema.columns, values),
            &schema.columns,
            values,
            &engine.fts_state.manager,
        )?;
    }
    Ok(())
}

/// Index columnar rows a SQL write stored, given their values in schema
/// order: text columns per field and whole, and a spatial profile's geohash.
pub(crate) fn index_columnar_rows<'a, S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: impl IntoIterator<Item = &'a [Value]>,
) -> Result<(), LiteError> {
    let Some(schema) = engine.columnar.schema(collection) else {
        return Ok(());
    };
    let profile = engine.columnar.profile(collection);
    let crs = engine.crs_context();
    for values in rows {
        let id = row_id(&schema.columns, values);
        index_row_text(
            collection,
            &id,
            &schema.columns,
            values,
            &engine.fts_state.manager,
        )?;
        index_geohash(
            collection,
            &id,
            &schema,
            profile.as_ref(),
            values,
            &engine.fts_state.manager,
            &crs,
        )?;
    }
    Ok(())
}

/// Remove the text entries of columnar rows a SQL delete removed.
pub(crate) fn remove_columnar_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    pks: &[Value],
) -> Result<(), LiteError> {
    for pk in pks {
        deindex_row_text(collection, &pk_row_id(pk), &engine.fts_state.manager)?;
    }
    Ok(())
}

/// Bring the text entries of strict rows in line with their stored state
/// after a SQL update or delete: a row that exists is re-indexed, a key with
/// no row is removed.
pub(crate) async fn reindex_strict_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    pks: &[Value],
) -> Result<(), LiteError> {
    let Some(schema) = engine.strict.schema(collection) else {
        return Ok(());
    };
    if schema.bitemporal {
        return Ok(());
    }
    for pk in pks {
        match engine.strict.get(collection, pk).await? {
            Some(values) => index_row_text(
                collection,
                &row_id(&schema.columns, &values),
                &schema.columns,
                &values,
                &engine.fts_state.manager,
            )?,
            None => deindex_row_text(collection, &pk_row_id(pk), &engine.fts_state.manager)?,
        }
    }
    Ok(())
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod prepared_tests {
    #[test]
    fn prepared_derived_publication_owns_send_state() {
        fn assert_send_static<T: Send + 'static>() {}
        assert_send_static::<super::PreparedDerivedPublication>();
    }
}
