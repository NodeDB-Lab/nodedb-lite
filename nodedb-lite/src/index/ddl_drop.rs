// SPDX-License-Identifier: Apache-2.0

//! The drop of every index on a collection, with the collection's rows and
//! its other in-memory state, published at the storage publication point.
//!
//! The drop's batch deletes every stored definition and entry of the
//! collection. A document index flushes with its rows, so its stored
//! definition and entries leave in that batch too. No restart reloads a
//! definition of a dropped collection.

use std::sync::Arc;

use nodedb_types::Namespace;
use tokio::sync::OwnedRwLockWriteGuard;

use crate::engine::fts::critical::CriticalCommits;
use crate::error::LiteError;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::{CommitId, PublishHook};
use crate::storage::publish_notes::PublishNotes;
use crate::storage::snapshot::{OrdinalDraws, SnapshotCore};
use crate::storage::source_commit::PreparedSourcePublication;

use super::catalog::IndexDef;
use super::ddl::{defs_of, durable};
use super::key;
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
    snapshots: Arc<SnapshotCore>,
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
        self.catalog
            .publish_drop(self.collection, &self.defs, &self.sorted, &mut self.notes);
        if let Some(publication) = self.publication.take() {
            self.notes.extend(publication.expose(commit));
        }
        self.snapshots.bump_structural(self.collection);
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
            let staged = self.stage_drop(storage, collection).await?;
            batch.extend(staged.batch);
            registry.check_writable("index ddl")?;
            Ok::<_, LiteError>((batch, staged.defs, staged.sorted))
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
            snapshots: Arc::clone(&registry.snapshots),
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

    /// Stage the drop of every index on `collection` for a batch the caller
    /// commits, under `ddl`, the write guard of this catalog's `durable_ddl`.
    ///
    /// Returns the batch writes and the catalog change, which the caller
    /// exposes at the batch's publication point. The caller holds `ddl`
    /// until that point, so no strict or key-value row write and no index
    /// DDL runs between the staging and the publication.
    pub(crate) async fn prepare_collection_drop<S: StorageEngine>(
        self: &Arc<Self>,
        storage: &S,
        registry: &CriticalCommits,
        collection: &str,
        ddl: &OwnedRwLockWriteGuard<()>,
    ) -> Result<(Vec<WriteOp>, PreparedIndexDrop), LiteError> {
        if !Arc::ptr_eq(OwnedRwLockWriteGuard::rwlock(ddl), &self.durable_ddl) {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "the index drop of '{collection}' holds the DDL lock of another catalog. \
                     Take the write guard of this catalog's durable_ddl"
                ),
            });
        }
        let staged = self.stage_drop(storage, collection).await?;
        registry.check_writable("index ddl")?;
        Ok((
            staged.batch,
            PreparedIndexDrop {
                catalog: Arc::clone(self),
                collection: collection.to_owned(),
                defs: staged.defs,
                sorted: staged.sorted,
                snapshots: Arc::clone(&registry.snapshots),
            },
        ))
    }

    /// Stage the removal of every index on `collection`: the writes of its
    /// strict and key-value definitions and entries, the deletes of its
    /// stored document definitions and entries, and the removal of its
    /// sorted indexes. Call with `durable_ddl` held for writing.
    async fn stage_drop<S: StorageEngine>(
        &self,
        storage: &S,
        collection: &str,
    ) -> Result<StagedDrop, LiteError> {
        let sorted = self
            .sorted_removal(storage, self.sorted_on(collection))
            .await?;
        let mut batch = sorted.ops;
        let defs = {
            let state = self.lock();
            let defs = defs_of(&state, collection);
            let mut scratch = state.scratch(&defs);
            batch.extend(drop_defs(&mut scratch, &defs, collection));
            defs
        };
        for def in defs.iter().filter(|def| !durable(def)) {
            batch.push(WriteOp::Delete {
                ns: Namespace::Meta,
                key: key::def_key(&def.collection, &def.name),
            });
            for (entry, _) in storage
                .scan_prefix(Namespace::Meta, &def.entry_prefix())
                .await?
            {
                batch.push(WriteOp::Delete {
                    ns: Namespace::Meta,
                    key: entry,
                });
            }
        }
        Ok(StagedDrop {
            batch,
            defs,
            sorted: sorted.names,
        })
    }

    /// Remove `defs`, the tombstones of `collection` and the sorted indexes
    /// `sorted` from the catalog, at the drop's publication point. The
    /// removed state drops after the gate.
    fn publish_drop(
        &self,
        collection: &str,
        defs: &[Arc<IndexDef>],
        sorted: &[String],
        notes: &mut PublishNotes,
    ) {
        let stored = {
            let mut state = self.lock();
            drop_defs(&mut state, defs, collection)
        };
        notes.defer_drop(stored);
        self.forget_sorted(sorted);
    }
}

/// The staged removal of every index on one collection.
struct StagedDrop {
    /// The batch writes of the removal.
    batch: Vec<WriteOp>,
    /// The definitions on the collection.
    defs: Vec<Arc<IndexDef>>,
    /// The names of the sorted indexes on the collection.
    sorted: Vec<String>,
}

/// The catalog side of a collection drop that commits in another source's
/// batch. Its exposure removes the definitions, the tombstones and the
/// sorted indexes of the collection from the catalog.
pub(crate) struct PreparedIndexDrop {
    catalog: Arc<IndexCatalog>,
    collection: String,
    defs: Vec<Arc<IndexDef>>,
    sorted: Vec<String>,
    snapshots: Arc<SnapshotCore>,
}

impl PreparedSourcePublication for PreparedIndexDrop {
    fn expose(self, _commit: CommitId) -> PublishNotes {
        let mut notes = PublishNotes::new();
        self.catalog
            .publish_drop(&self.collection, &self.defs, &self.sorted, &mut notes);
        self.snapshots.bump_structural(&self.collection);
        notes
    }

    fn abort(self, error: LiteError) -> LiteError {
        error
    }

    fn abandon(self) {}
}

#[cfg(test)]
#[path = "ddl_drop_tests.rs"]
mod tests;
