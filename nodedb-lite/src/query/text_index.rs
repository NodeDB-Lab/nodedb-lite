// SPDX-License-Identifier: Apache-2.0

//! Text-index upkeep for SQL writes.
//!
//! Prepared sources stage text changes and build sparse candidates before storage.
//! Schemaless sources also prepare document indexes here.
//! Strict scalar indexes stay with their strict source candidate.

use nodedb_types::value::Value;

#[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
use crate::engine::fts::maintain::FtsOutbound;
#[cfg(feature = "fts")]
use crate::engine::fts::manager::{TextPreparation, TextStamp};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

#[cfg(feature = "columnar")]
#[path = "text_index_columnar.rs"]
mod columnar;
#[path = "text_index_hydration.rs"]
mod hydration;
#[path = "text_index_strict.rs"]
mod strict;
#[cfg(feature = "columnar")]
pub(crate) use columnar::{
    ColumnarDerivedContext, prepare_columnar_derived_publication, prepare_columnar_derived_with,
};
#[cfg(feature = "vector")]
pub(crate) use hydration::native_index_fields;
pub(crate) use hydration::{
    NativeRow, hydrate_native_text_hits, native_rows, native_text_allowed_ids, publish_native_ids,
};
#[cfg(feature = "fts")]
pub(crate) use strict::prepare_strict_derived_publication;
#[cfg(not(feature = "fts"))]
pub(crate) use strict::prepare_strict_derived_publication_no_fts;

pub(crate) struct PreparedDerivedPublication<S: StorageEngine> {
    #[cfg(feature = "fts")]
    fts: std::sync::Arc<crate::engine::fts::FtsState>,
    indexes: std::sync::Arc<crate::index::IndexCatalog>,
    #[cfg(feature = "fts")]
    text: Option<crate::engine::fts::manager::TextPreparation>,
    #[cfg(feature = "fts")]
    text_error: Option<LiteError>,
    document: Option<crate::index::prepared::PreparedDocumentIndexes>,
    sparse_state: std::sync::Arc<crate::engine::sparse_vector::SparseVectorState>,
    sparse: crate::engine::sparse_vector::prepared::PreparedSparseDocuments,
    #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
    outbound: Option<crate::sync::outbound::fts::PreparedFtsEntries<S>>,
    #[cfg(any(target_arch = "wasm32", not(feature = "fts")))]
    storage_type: std::marker::PhantomData<S>,
    writes: Vec<crate::storage::engine::WriteOp>,
}

const DERIVED_APPLY_CHUNK_SIZE: usize = 64;

impl<S: StorageEngine> PreparedDerivedPublication<S> {
    pub(super) fn empty(
        engine: &LiteQueryEngine<S>,
        sparse: crate::engine::sparse_vector::prepared::PreparedSparseDocuments,
    ) -> Self {
        Self {
            #[cfg(feature = "fts")]
            fts: std::sync::Arc::clone(&engine.fts_state),
            indexes: std::sync::Arc::clone(&engine.indexes),
            #[cfg(feature = "fts")]
            text: None,
            #[cfg(feature = "fts")]
            text_error: None,
            document: None,
            sparse_state: std::sync::Arc::clone(&engine.sparse_state),
            sparse,
            #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
            outbound: None,
            #[cfg(any(target_arch = "wasm32", not(feature = "fts")))]
            storage_type: std::marker::PhantomData,
            writes: Vec::new(),
        }
    }

    pub(crate) fn take_writes(&mut self) -> Vec<crate::storage::engine::WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// Commit `writes` after this publication's own writes in the batch.
    pub(crate) fn append_writes(&mut self, writes: Vec<crate::storage::engine::WriteOp>) {
        self.writes.extend(writes);
    }

    #[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
    pub(crate) fn take_outbound(
        &mut self,
    ) -> Option<crate::sync::outbound::fts::PreparedFtsEntries<S>> {
        self.outbound.take()
    }

    /// Stage work that stays invisible until [`Self::expose`]. The reader gate is free.
    pub(crate) fn apply(&mut self, _commit: CommitId) {
        use crate::nodedb::lock_ext::LockExt;

        loop {
            let more = self
                .sparse_state
                .manager
                .lock_or_recover()
                .apply_chunk(&mut self.sparse, DERIVED_APPLY_CHUNK_SIZE);
            if !more {
                break;
            }
        }
        #[cfg(feature = "fts")]
        apply_text_chunks(&self.fts, &mut self.text, &mut self.text_error);
    }

    /// Publish the derived state of a committed batch.
    ///
    /// The storage reader gate is held for write. A failed text publication logs after the gate.
    pub(crate) fn expose(self, _commit: CommitId) -> PublishNotes {
        use crate::nodedb::lock_ext::LockExt;

        #[cfg(not(feature = "fts"))]
        let notes = PublishNotes::new();
        #[cfg(feature = "fts")]
        let mut notes = PublishNotes::new();

        if let Some(document) = self.document {
            self.indexes.publish_document_changes(document);
        }
        self.sparse_state
            .manager
            .lock_or_recover()
            .publish_document_changes(self.sparse);
        #[cfg(feature = "fts")]
        expose_text_stage(&self.fts, self.text_error, self.text, &mut notes);
        notes
    }
}

/// Staged FTS document mutation without sparse or secondary-index coupling.
#[cfg(feature = "fts")]
pub(crate) struct PreparedTextPublication {
    fts: std::sync::Arc<crate::engine::fts::FtsState>,
    text: Option<TextPreparation>,
    error: Option<LiteError>,
}

#[cfg(feature = "fts")]
impl PreparedTextPublication {
    pub(crate) fn new(
        fts: std::sync::Arc<crate::engine::fts::FtsState>,
        text: TextPreparation,
    ) -> Self {
        Self {
            fts,
            text: Some(text),
            error: None,
        }
    }
}

/// Clears a collection's FTS suspension once a committed `TRUNCATE` clears its rows.
#[cfg(feature = "fts")]
pub(crate) struct ClearTextSuspended {
    fts: std::sync::Arc<crate::engine::fts::FtsState>,
    collection: String,
    recreate_declared: bool,
}

#[cfg(feature = "fts")]
impl ClearTextSuspended {
    pub(crate) fn new(
        fts: std::sync::Arc<crate::engine::fts::FtsState>,
        collection: impl Into<String>,
        recreate_declared: bool,
    ) -> Self {
        Self {
            fts,
            collection: collection.into(),
            recreate_declared,
        }
    }
}

#[cfg(feature = "fts")]
impl crate::query::document_ops::source_commit::SourceCommitFinalizer for ClearTextSuspended {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        use crate::nodedb::lock_ext::LockExt;

        let mut notes = PublishNotes::new();
        let cleared = {
            let mut manager = self.fts.manager.lock_or_recover();
            if manager.is_suspended(&self.collection) {
                manager.drop_collection(&self.collection).and_then(|()| {
                    if self.recreate_declared {
                        manager.ensure_declaration_indices()
                    } else {
                        Ok(())
                    }
                })
            } else {
                Ok(())
            }
        };
        if let Err(error) = cleared {
            let fts = std::sync::Arc::clone(&self.fts);
            notes.after_gate(move || {
                fts.commits.fence(format!(
                    "a committed TRUNCATE could not clear or restore its text indexes: {error}"
                ));
            });
        }
        notes
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

#[cfg(feature = "fts")]
impl PreparedSourcePublication for PreparedTextPublication {
    fn apply(&mut self, _commit: CommitId) {
        apply_text_chunks(&self.fts, &mut self.text, &mut self.error);
    }

    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        expose_text_stage(&self.fts, self.error, self.text, &mut notes);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

#[cfg(feature = "fts")]
fn apply_text_chunks(
    fts: &crate::engine::fts::FtsState,
    text: &mut Option<TextPreparation>,
    text_error: &mut Option<LiteError>,
) {
    use crate::nodedb::lock_ext::LockExt;

    if let Some(TextPreparation::Publish(prepared)) = text
        && text_error.is_none()
    {
        loop {
            let more = {
                let mut manager = fts.manager.lock_or_recover();
                manager.apply_chunk(prepared, DERIVED_APPLY_CHUNK_SIZE)
            };
            match more {
                Ok(true) => {}
                Ok(false) => break,
                Err(error) => {
                    *text_error = Some(error);
                    break;
                }
            }
        }
    }
}

#[cfg(feature = "fts")]
fn expose_text_stage(
    fts: &crate::engine::fts::FtsState,
    text_error: Option<LiteError>,
    text: Option<TextPreparation>,
    notes: &mut PublishNotes,
) {
    use crate::nodedb::lock_ext::LockExt;

    match (text_error, text) {
        (Some(error), _) => {
            fts.distrust_checkpoint();
            notes.after_gate(move || {
                tracing::error!(
                    %error,
                    "text publication failed after commit; reopen rebuilds the collection's text from stored rows"
                );
            });
        }
        (None, Some(TextPreparation::Suspend { collection, reason })) => {
            fts.distrust_checkpoint();
            let suspended = fts
                .manager
                .lock_or_recover()
                .suspend_collection(&collection, reason.clone());
            notes.after_gate(move || match suspended {
                Ok(()) => tracing::warn!(
                    collection = %collection,
                    reason = %reason,
                    "full-text search suspended for collection due to FTS memory budget; collection writes remain accepted"
                ),
                Err(error) => tracing::error!(
                    collection = %collection,
                    %error,
                    "text suspension failed after commit; reopen rebuilds the collection's text from stored rows"
                ),
            });
        }
        (None, Some(TextPreparation::Publish(prepared))) => {
            let published = fts
                .manager
                .lock_or_recover()
                .finish_collection_documents(prepared);
            // The committed rows stay the truth. The collection refuses text reads,
            // and the checkpoint stays incomplete, so the next open rebuilds it.
            if let Err(error) = published {
                fts.distrust_checkpoint();
                notes.after_gate(move || {
                    tracing::error!(
                        %error,
                        "text publication failed after commit; reopen rebuilds the collection's text from stored rows"
                    );
                });
            }
        }
        (None, None) => {}
    }
}

/// Hold source admission, the collection lease, and `durable_ddl` through publication.
#[cfg(feature = "fts")]
pub(crate) async fn prepare_derived_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
    read_current: impl Fn(&str) -> Result<Option<Value>, LiteError>,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    prepare_derived_with_removals(
        engine,
        collection,
        rows,
        stamp,
        sync_enabled,
        read_current,
        &[],
    )
    .await
}

/// [`prepare_derived_publication`] with additional collection text removals
/// (such as retired storage identities during format conversion).
#[cfg(feature = "fts")]
pub(crate) async fn prepare_derived_with_removals<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
    read_current: impl Fn(&str) -> Result<Option<Value>, LiteError>,
    extra_text_removals: &[(&str, TextStamp)],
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
        extra_text_removals,
    )
    .await
}

/// [`prepare_derived_publication`] for rows Origin already judged.
///
/// Secondary, unique and sparse-vector entries follow the merged rows, and no
/// unique refusal runs.
#[cfg(feature = "fts")]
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
        &[],
    )
    .await
}

/// Prepare strict source overlays while its scalar candidate owns strict indexes.
/// [`prepare_strict_derived_publication`] with additional collection text removals.
#[cfg(feature = "fts")]
pub(crate) async fn prepare_strict_derived_with_removals<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
    extra_text_removals: &[(&str, TextStamp)],
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    prepare_collection_publication(
        engine,
        collection,
        rows,
        stamp,
        sync_enabled,
        None,
        extra_text_removals,
    )
    .await
}

#[cfg(feature = "fts")]
async fn prepare_collection_publication<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    stamp: TextStamp,
    sync_enabled: bool,
    mut document: Option<crate::index::prepared::PreparedDocumentIndexes>,
    extra_text_removals: &[(&str, TextStamp)],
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
        .prepare_document_changes_at(collection, rows, stamp.ordinal)?;
    writes.extend(sparse.take_writes());
    let text = if crate::nodedb::collection::is_reserved_collection(collection) {
        None
    } else if extra_text_removals.is_empty() {
        Some(
            engine
                .fts_state
                .manager
                .lock_or_recover()
                .prepare_collection_documents_degradable(collection, rows, stamp)?,
        )
    } else {
        let mut versions: Vec<_> = rows
            .iter()
            .map(|(id, body)| crate::engine::fts::manager::PreparedTextRow {
                id,
                body: body.as_ref(),
                stamp,
                geohash: None,
            })
            .collect();
        for &(id, removal_stamp) in extra_text_removals {
            versions.push(crate::engine::fts::manager::PreparedTextRow {
                id,
                body: None,
                stamp: removal_stamp,
                geohash: None,
            });
        }
        let (candidate, mut entries) = engine
            .fts_state
            .manager
            .lock_or_recover()
            .prepare_collection_versions_degradable(collection, &versions, false)?;
        entries.truncate(rows.len());
        Some((candidate, entries))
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
        text_error: None,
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
#[cfg(all(not(target_arch = "wasm32"), feature = "fts"))]
fn outbound<S: StorageEngine>(engine: &LiteQueryEngine<S>) -> Option<&FtsOutbound<S>> {
    engine.fts_outbound.as_deref()
}

/// Prepare document secondary indexes and sparse vectors without FTS.
#[cfg(not(feature = "fts"))]
pub(crate) async fn prepare_derived_no_fts<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    keep_history: bool,
    ordinal: i64,
    authoritative: bool,
    read_current: impl Fn(&str) -> Result<Option<Value>, LiteError>,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    let document = if authoritative {
        engine
            .indexes
            .prepare_authoritative_document_changes(collection, rows, keep_history)
    } else {
        engine
            .indexes
            .prepare_document_changes(collection, rows, keep_history, read_current)?
    };
    prepare_collection_no_fts(engine, collection, rows, ordinal, Some(document))
}

#[cfg(not(feature = "fts"))]
pub(super) fn prepare_collection_no_fts<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[(&str, Option<Value>)],
    ordinal: i64,
    mut document: Option<crate::index::prepared::PreparedDocumentIndexes>,
) -> Result<PreparedDerivedPublication<S>, LiteError> {
    use crate::nodedb::lock_ext::LockExt;

    let mut writes = document
        .as_mut()
        .map(crate::index::prepared::PreparedDocumentIndexes::take_writes)
        .unwrap_or_default();
    let mut sparse = engine
        .sparse_state
        .manager
        .lock_or_recover()
        .prepare_document_changes_at(collection, rows, ordinal)?;
    writes.extend(sparse.take_writes());
    Ok(PreparedDerivedPublication {
        indexes: std::sync::Arc::clone(&engine.indexes),
        document,
        sparse_state: std::sync::Arc::clone(&engine.sparse_state),
        sparse,
        storage_type: std::marker::PhantomData,
        writes,
    })
}

#[cfg(all(test, not(target_arch = "wasm32")))]
#[path = "text_index_prepared_tests.rs"]
mod prepared_tests;
