// SPDX-License-Identifier: Apache-2.0

//! The clear of every sparse entry of whole collections, and the
//! replacement of a converted collection's entries, held until their
//! durable commit.
//!
//! The batch of a truncate, purge or drop removes every source row and
//! every checkpoint blob of each cleared collection. The live indexes drop
//! the collections only after the batch commits.
//!
//! A document change of a cleared collection in the same batch keeps none
//! of the entries the collection held. While a prepared clear lives, the
//! manager marks its collections, so such a change writes its checkpoint
//! blobs from its own rows only. The mark ends when the clear publishes,
//! aborts, is abandoned or is dropped.

use std::sync::Arc;

use nodedb_types::Value;

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::document_ops::source_commit::SourceCommitFinalizer;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::prepared::PreparedSparseDocuments;
use super::state::SparseVectorState;
use super::{checkpoint, source};

/// The prepared clear of the sparse entries of some collections.
pub(crate) struct PreparedSparseClear {
    state: Arc<SparseVectorState>,
    collections: Vec<String>,
    writes: Vec<WriteOp>,
}

impl PreparedSparseClear {
    /// Prepare the clear of every sparse entry of `collections`.
    ///
    /// Call it under write admission, before the document changes of the
    /// same batch prepare. The admission holds until the commit resolves.
    pub(crate) async fn prepare<S: StorageEngine>(
        state: &Arc<SparseVectorState>,
        storage: &S,
        collections: &[&str],
    ) -> Result<Self, LiteError> {
        let mut writes = Vec::new();
        for collection in collections {
            writes.extend(source::collection_deletes(storage, collection).await?);
            writes.extend(checkpoint::collection_deletes(storage, collection).await?);
        }
        let collections: Vec<String> = collections.iter().map(|name| (*name).to_owned()).collect();
        {
            let mut manager = state.manager.lock_or_recover();
            for collection in &collections {
                manager.begin_clear(collection);
            }
        }
        Ok(Self {
            state: Arc::clone(state),
            collections,
            writes,
        })
    }

    /// Whether the clear changes nothing: no stored row or blob and no live
    /// index of its collections.
    pub(crate) fn is_empty(&self) -> bool {
        if !self.writes.is_empty() {
            return false;
        }
        let manager = self.state.manager.lock_or_recover();
        !self
            .collections
            .iter()
            .any(|collection| manager.has_collection(collection))
    }

    /// The deletes of the clear's batch.
    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// Drop every live index of the cleared collections. The removed indexes
    /// drop after the gate.
    fn expose_into(&self, notes: &mut PublishNotes) {
        let mut manager = self.state.manager.lock_or_recover();
        for collection in &self.collections {
            notes.defer_drop(manager.clear_collection(collection));
        }
    }
}

impl Drop for PreparedSparseClear {
    fn drop(&mut self) {
        let mut manager = self.state.manager.lock_or_recover();
        for collection in &self.collections {
            manager.end_clear(collection);
        }
    }
}

impl PreparedSourcePublication for PreparedSparseClear {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        self.expose_into(&mut notes);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

impl SourceCommitFinalizer for PreparedSparseClear {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        self.expose_into(&mut notes);
        notes
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

/// The replacement of every sparse entry of one collection with the entries
/// its converted rows derive, held until its durable commit.
///
/// A conversion gives each row a new id. The batch removes every entry,
/// source row and checkpoint blob of the collection, and writes the blobs
/// the converted rows derive. The live indexes change only after the batch
/// commits.
pub(crate) struct PreparedSparseReplacement {
    clear: PreparedSparseClear,
    documents: PreparedSparseDocuments,
}

impl PreparedSparseReplacement {
    /// Prepare the replacement of every entry of `collection` with the
    /// entries `rows` derive. Each row is `(id, fields)`.
    ///
    /// Call it under write admission. The admission holds until the commit
    /// resolves.
    pub(crate) async fn prepare<S: StorageEngine>(
        state: &Arc<SparseVectorState>,
        storage: &S,
        collection: &str,
        rows: &[(&str, Option<Value>)],
    ) -> Result<Self, LiteError> {
        let clear = PreparedSparseClear::prepare(state, storage, &[collection]).await?;
        let documents = state
            .manager
            .lock_or_recover()
            .prepare_document_changes(collection, rows)?;
        Ok(Self { clear, documents })
    }

    /// Whether the replacement changes nothing.
    pub(crate) fn is_empty(&self) -> bool {
        self.clear.is_empty() && !self.documents.has_writes()
    }

    /// The writes of the replacement's batch: the clear's deletes, then the
    /// blobs of the converted rows.
    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        let mut writes = self.clear.take_writes();
        writes.extend(self.documents.take_writes());
        writes
    }
}

impl PreparedSourcePublication for PreparedSparseReplacement {
    fn expose(self, commit: CommitId) -> PublishNotes {
        let Self { clear, documents } = self;
        let state = Arc::clone(&clear.state);
        let notes = clear.expose(commit);
        state
            .manager
            .lock_or_recover()
            .publish_document_changes(documents);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

#[cfg(test)]
mod tests {
    use nodedb_types::{SparseVector, Value};

    use super::super::key::SparseIndexKey;
    use super::*;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use crate::storage::publish_hook::UNNUMBERED_COMMIT;

    fn vector(entries: &[(u32, f32)]) -> SparseVector {
        SparseVector::from_entries(entries.to_vec()).unwrap()
    }

    #[tokio::test]
    async fn a_document_change_during_a_clear_keeps_no_earlier_entry() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let state = Arc::new(SparseVectorState::new());
        state
            .manager
            .lock_or_recover()
            .index_document("c", "f", "public", &vector(&[(1, 1.0)]));
        let clear = PreparedSparseClear::prepare(&state, &storage, &["c"])
            .await
            .unwrap();
        assert!(!clear.is_empty());
        let row = Value::Object(
            [("f".to_owned(), Value::String("{1: 2.0}".into()))]
                .into_iter()
                .collect(),
        );
        let mut change = state
            .manager
            .lock_or_recover()
            .prepare_document_changes("c", &[("doc", Some(row))])
            .unwrap();
        let writes = change.take_writes();
        storage.batch_write(&writes).await.unwrap();
        let restored = checkpoint::restore_sparse(&storage).await.unwrap().unwrap();
        let index = restored
            .get(&SparseIndexKey::new("c", "f"))
            .expect("rewritten index");
        assert_eq!(index.documents(), vec![("doc".to_owned(), vec![(1, 2.0)])]);

        clear.expose(UNNUMBERED_COMMIT).handle();
        let mut manager = state.manager.lock_or_recover();
        assert!(!manager.is_clearing("c"));
        manager.publish_document_changes(change);
        let hits = manager.search("c", "f", &vector(&[(1, 1.0)]), 10);
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].doc_id, "doc");
    }

    #[tokio::test]
    async fn a_dropped_clear_ends_its_mark_and_changes_nothing() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let state = Arc::new(SparseVectorState::new());
        state
            .manager
            .lock_or_recover()
            .index_document("c", "f", "kept", &vector(&[(1, 1.0)]));
        let clear = PreparedSparseClear::prepare(&state, &storage, &["c"])
            .await
            .unwrap();
        assert!(state.manager.lock_or_recover().is_clearing("c"));
        drop(clear);
        let manager = state.manager.lock_or_recover();
        assert!(!manager.is_clearing("c"));
        assert!(manager.holds(&SparseIndexKey::new("c", "f"), "kept"));
    }
}
