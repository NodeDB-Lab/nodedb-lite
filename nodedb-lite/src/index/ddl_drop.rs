// SPDX-License-Identifier: Apache-2.0

//! The drop of every index on a collection, with the collection's rows and
//! its other in-memory state, published at the storage publication point.

use std::sync::Arc;

use crate::engine::fts::critical::CriticalCommits;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::{CommitId, PublishHook};
use crate::storage::publish_notes::PublishNotes;
use crate::storage::snapshot::OrdinalDraws;
use crate::storage::source_commit::PreparedSourcePublication;

use super::catalog::IndexDef;
use super::ddl::{defs_of, durable};
use super::store::{IndexCatalog, IndexState};

/// Remove `defs` and the tombstones of `collection` from `state`.
/// Returns the storage writes of the strict and key-value definitions.
fn drop_defs(state: &mut IndexState, defs: &[Arc<IndexDef>], collection: &str) -> Vec<WriteOp> {
    let mut ops = Vec::new();
    for def in defs {
        let (_, written) = state.collecting(durable(def), |s| s.remove_def(&def.name));
        ops.extend(written);
    }
    state.tombstoned.retain(|(c, _)| c != collection);
    ops
}

/// The in-memory side of a collection drop, run at the storage publication point.
///
/// `at_publish` removes the definitions and sorted indexes from the catalog,
/// then exposes `publication`, under the reader gate.
struct CollectionDrop<'a, P: PreparedSourcePublication> {
    catalog: &'a IndexCatalog,
    collection: &'a str,
    defs: Vec<Arc<IndexDef>>,
    sorted: Vec<String>,
    publication: Option<P>,
    notes: PublishNotes,
    /// The ordinals the drop's admission drew. `None` for a drop no admission stamps.
    draws: Option<Arc<OrdinalDraws>>,
    ran: bool,
}

impl<P: PreparedSourcePublication> PublishHook for CollectionDrop<'_, P> {
    fn after_durable(&mut self, commit: CommitId) {
        if let Some(publication) = &mut self.publication {
            publication.apply(commit);
        }
    }

    fn at_publish(&mut self, commit: CommitId) {
        let stored = {
            let mut state = self.catalog.lock();
            drop_defs(&mut state, &self.defs, self.collection)
        };
        self.notes.defer_drop(stored);
        self.catalog.forget_sorted(&self.sorted);
        if let Some(publication) = self.publication.take() {
            self.notes.extend(publication.expose(commit));
        }
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }

    fn draws(&self) -> Option<&OrdinalDraws> {
        self.draws.as_deref()
    }
}

impl IndexCatalog {
    /// Remove every index on `collection`, secondary and sorted,
    /// definitions and entries, and its tombstones: what dropping the
    /// collection does to its indexes. The writes `rows` returns — the drop
    /// of the collection's rows — commit in the same storage batch.
    ///
    /// `rows` runs with no strict or key-value row write in progress, and
    /// none starts until the drop is applied. The batch commits even when
    /// empty, so the catalog change and `publication` always expose under
    /// the storage reader gate. Their deferred notes run after the commit.
    /// `draws`, the ordinals of the drop's admission, publish with it.
    /// An error before the publication point aborts `publication`.
    pub(crate) async fn drop_collection_with<S, F, Fut, P>(
        &self,
        storage: &S,
        registry: &CriticalCommits,
        collection: &str,
        rows: F,
        publication: P,
        draws: Option<Arc<OrdinalDraws>>,
    ) -> Result<(), LiteError>
    where
        S: StorageEngine,
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Vec<WriteOp>, LiteError>>,
        P: PreparedSourcePublication,
    {
        let _ddl = match self.admit_ddl(registry).await {
            Ok(guard) => guard,
            Err(error) => return Err(publication.abort(error)),
        };
        let staged = async {
            let mut batch = rows().await?;
            let sorted = self
                .sorted_removal(storage, self.sorted_on(collection))
                .await?;
            batch.extend(sorted.ops);
            let defs = {
                let state = self.lock();
                let defs = defs_of(&state, collection);
                let mut scratch = state.scratch(&defs);
                batch.extend(drop_defs(&mut scratch, &defs, collection));
                defs
            };
            registry.check_writable("index ddl")?;
            Ok::<_, LiteError>((batch, defs, sorted.names))
        }
        .await;
        let (batch, defs, sorted) = match staged {
            Ok(staged) => staged,
            Err(error) => return Err(publication.abort(error)),
        };
        let mut hook = CollectionDrop {
            catalog: self,
            collection,
            defs,
            sorted,
            publication: Some(publication),
            notes: PublishNotes::new(),
            draws,
            ran: false,
        };
        let outcome = storage.batch_write_published(&batch, &mut hook).await;
        let CollectionDrop {
            publication, notes, ..
        } = hook;
        notes.handle();
        match outcome {
            Ok(_) => Ok(()),
            Err(error) => Err(publication.abort(error)),
        }
    }
}

#[cfg(test)]
#[path = "ddl_drop_tests.rs"]
mod tests;
