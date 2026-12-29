// SPDX-License-Identifier: Apache-2.0
//! The derived state a purge removes, staged before its batch and published after it.

use std::sync::Arc;

use crate::engine::fts::FtsState;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::PreparedCollectionMutation;
use crate::engine::sparse_vector::SparseVectorState;
use crate::engine::sparse_vector::prepared::PreparedSparseDocuments;
#[cfg(feature = "vector")]
use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::index::IndexCatalog;
use crate::index::prepared::PreparedDocumentIndexes;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

/// What the derived removals of one purge cover.
#[derive(Default)]
pub(super) struct DerivedCounts {
    pub(super) index_entries: u64,
    pub(super) sparse_indexes: u64,
    pub(super) spatial_entries: u64,
    pub(super) text: bool,
}

/// Index, sparse-vector, text, R-tree and vector-span removals of one document.
///
/// Each removal stays private until the batch commits. Publication runs
/// after the vector sources publish, so it also drops the spans their
/// deletes end.
pub(super) struct PurgeDerived<S: StorageEngine> {
    #[cfg(feature = "fts")]
    fts: Arc<FtsState>,
    indexes: Arc<IndexCatalog>,
    sparse_state: Arc<SparseVectorState>,
    #[cfg(feature = "vector")]
    vector_state: Arc<VectorState<S>>,
    #[cfg(feature = "spatial")]
    spatial: Arc<std::sync::Mutex<crate::engine::spatial::SpatialIndexManager>>,
    document: Option<PreparedDocumentIndexes>,
    sparse: PreparedSparseDocuments,
    #[cfg(feature = "fts")]
    text: PreparedCollectionMutation,
    #[cfg(feature = "vector")]
    spans: Vec<VectorIndexKey>,
    #[cfg(feature = "spatial")]
    collection: String,
    #[cfg(any(feature = "spatial", feature = "vector"))]
    doc_id: String,
    #[cfg(not(feature = "vector"))]
    _storage: std::marker::PhantomData<S>,
}

impl<S: StorageEngine> PurgeDerived<S> {
    /// Stage the removal of `doc_id` of `collection` from its derived state.
    ///
    /// `document_indexes` stages the schemaless secondary-index entries. A
    /// strict collection stages its entries with its row candidate instead.
    /// Each entry goes, the entries of a deleted bitemporal row included,
    /// and the row loses its tombstone mark. `spans` names the vector
    /// indexes whose spans of the document publication drops.
    /// `spatial_sources` removes every spatial source row of the document,
    /// as `source::document_deletes` reads them.
    ///
    /// The caller holds text mutation admission. Returns the removals, their
    /// batch writes and what they cover.
    pub(super) fn prepare(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        doc_id: &str,
        document_indexes: bool,
        #[cfg(feature = "vector")] spans: Vec<VectorIndexKey>,
        spatial_sources: Vec<WriteOp>,
    ) -> Result<(Self, Vec<WriteOp>, DerivedCounts), LiteError> {
        let removed = [(doc_id, None)];
        let mut counts = DerivedCounts::default();
        let mut writes = Vec::new();
        let document = if document_indexes {
            let mut prepared = engine
                .indexes
                .prepare_authoritative_document_changes(collection, &removed, false);
            counts.index_entries = prepared.removed_entries();
            writes.extend(prepared.take_writes());
            Some(prepared)
        } else {
            None
        };
        let sparse = {
            let manager = engine.sparse_state.manager.lock_or_recover();
            counts.sparse_indexes = manager.indexes_holding(collection, doc_id);
            let mut sparse = manager.prepare_document_changes(collection, &removed)?;
            writes.extend(sparse.take_writes());
            sparse
        };
        #[cfg(feature = "fts")]
        let text = {
            let text = engine
                .fts_state
                .manager
                .lock_or_recover()
                .purge_document(collection, doc_id)?;
            counts.text = text.changes_text();
            writes.push(crate::engine::fts::checkpoint::checkpoint_incomplete_op()?);
            text
        };
        #[cfg(feature = "spatial")]
        {
            let spatial_entries = engine
                .spatial
                .lock_or_recover()
                .document_entries(collection, doc_id);
            counts.spatial_entries = u64::try_from(spatial_entries).unwrap_or(u64::MAX);
            // The document's spatial source rows leave in the purge's batch. The
            // stored checkpoint still holds the erased entries, so the batch
            // marks it behind the source rows.
            let spatial_changed = spatial_entries > 0 || !spatial_sources.is_empty();
            writes.extend(spatial_sources);
            if spatial_changed {
                writes.push(crate::engine::spatial::trust::incomplete_op()?);
            }
        }
        #[cfg(not(feature = "spatial"))]
        writes.extend(spatial_sources);
        #[cfg(not(any(feature = "fts", feature = "spatial", feature = "vector")))]
        let _ = (collection, doc_id);
        let derived = Self {
            #[cfg(feature = "fts")]
            fts: Arc::clone(&engine.fts_state),
            indexes: Arc::clone(&engine.indexes),
            sparse_state: Arc::clone(&engine.sparse_state),
            #[cfg(feature = "vector")]
            vector_state: Arc::clone(&engine.vector_state),
            #[cfg(feature = "spatial")]
            spatial: Arc::clone(&engine.spatial),
            document,
            sparse,
            #[cfg(feature = "fts")]
            text,
            #[cfg(feature = "vector")]
            spans,
            #[cfg(feature = "spatial")]
            collection: collection.to_owned(),
            #[cfg(any(feature = "spatial", feature = "vector"))]
            doc_id: doc_id.to_owned(),
            #[cfg(not(feature = "vector"))]
            _storage: std::marker::PhantomData,
        };
        Ok((derived, writes, counts))
    }
}

impl<S: StorageEngine> PreparedSourcePublication for PurgeDerived<S> {
    /// A failed text publication logs after the gate.
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        if let Some(document) = self.document {
            self.indexes.publish_document_changes(document);
        }
        self.sparse_state
            .manager
            .lock_or_recover()
            .publish_document_changes(self.sparse);
        #[cfg(feature = "fts")]
        {
            let published = self
                .fts
                .manager
                .lock_or_recover()
                .publish_collection_documents(self.text);
            // The committed rows stay the truth. The checkpoint stays incomplete,
            // so the next open rebuilds the text from stored rows.
            if let Err(error) = published {
                self.fts.distrust_checkpoint();
                notes.after_gate(move || {
                    tracing::error!(
                        %error,
                        "text purge publication failed after commit; reopen rebuilds the collection's text from stored rows"
                    );
                });
            }
        }
        // Each R-tree is derived state. The batch removed the document's
        // source rows, and the flush after the purge rewrites the checkpoint
        // without it.
        #[cfg(feature = "spatial")]
        self.spatial
            .lock_or_recover()
            .purge_document(&self.collection, &self.doc_id);
        #[cfg(feature = "vector")]
        {
            let mut spans = self.vector_state.node_spans.lock_or_recover();
            for key in &self.spans {
                spans.forget_doc(key, &self.doc_id);
            }
        }
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}
