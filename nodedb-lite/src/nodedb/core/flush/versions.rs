// SPDX-License-Identifier: Apache-2.0

//! The version purge of `NodeDbLite::flush`.
//!
//! The purge horizon is the store's snapshot horizon: the lowest open
//! snapshot pin, or the published ordinal high-water when no pin is open.
//!
//! Each columnar collection flushes its memtable when it reached its
//! threshold, purges every row version below its horizon, compacts the
//! segments the purge thinned, and persists its state when it changed. A
//! collection that is not bitemporal purges at the horizon. A bitemporal
//! one keeps its whole history: Lite has no audit window on a columnar
//! collection, and Origin keeps all history without one.
//!
//! Each HNSW index, each R-tree, and each text index keeps the entries its
//! writes ended. The purge drops them below the same horizon for a
//! collection that is not bitemporal, and none for a bitemporal one, which
//! keeps its whole history as its columnar rows do.
//!
//! A text write that stores no durable document version ends its text
//! transiently. The purge drops each transient ended text at or below the
//! horizon in every collection, bitemporal ones included, and releases its
//! memory.

use std::collections::HashMap;

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::nodedb::lock_ext::LockExt;
use crate::query::search_cut::collection_is_bitemporal;
use crate::storage::engine::StorageEngine;

use super::super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Purge ended vector, R-tree, text, and sparse versions of
    /// non-bitemporal collections at the snapshot horizon.
    pub(super) async fn purge_index_versions(&self) -> NodeDbResult<()> {
        let vector_keys = self.vector_state.node_spans.lock_or_recover().index_keys();
        let tree_keys = self.spatial.lock_or_recover().tree_keys();
        let text_collections = self.fts_state.manager.lock_or_recover().text_collections();
        let sparse_collections = self.sparse_state.manager.lock_or_recover().collections();
        let names = vector_keys
            .iter()
            .map(|key| key.collection())
            .chain(tree_keys.iter().map(|(collection, _)| collection.as_str()))
            .chain(text_collections.iter().map(String::as_str))
            .chain(sparse_collections.iter().map(String::as_str));
        let collections = self.history_keepers(names).await?;
        let horizon = self.fts_state.commits.snapshots.horizon();
        let purges = |name: &str| collections.get(name).is_some_and(|keeps| !keeps);
        let vector_purged = self.purge_vector_spans(&vector_keys, &purges, horizon);
        let mut tree_purged = 0;
        {
            let mut spatial = self.spatial.lock_or_recover();
            for (collection, field) in tree_keys.iter().filter(|(c, _)| purges(c)) {
                tree_purged += spatial.purge_versions_below(collection, field, horizon);
            }
        }
        let (text_purged, _) = self
            .fts_state
            .manager
            .lock_or_recover()
            .purge_versions_below_collections(
                &|collection| purges(collection).then_some(horizon),
                horizon,
            )
            .map_err(NodeDbError::from)?;
        let (sparse_purged, _) = self
            .sparse_state
            .manager
            .lock_or_recover()
            .purge_versions_below_collections(&|collection| purges(collection).then_some(horizon));
        let has_remaining = {
            let spans = self.vector_state.node_spans.lock_or_recover();
            vector_keys
                .iter()
                .filter(|k| purges(k.collection()))
                .any(|k| spans.index(k).is_some_and(|s| !s.is_empty()))
        } || {
            let spatial = self.spatial.lock_or_recover();
            tree_keys
                .iter()
                .filter(|(c, _)| purges(c))
                .any(|(c, f)| spatial.ended_len(c, f) > 0)
        } || self
            .fts_state
            .manager
            .lock_or_recover()
            .has_pending_purge(&purges)
            || self
                .sparse_state
                .manager
                .lock_or_recover()
                .has_ended_matching(&purges);
        self.pending_purge_horizon.store(
            if has_remaining { horizon } else { i64::MAX },
            std::sync::atomic::Ordering::Release,
        );
        if vector_purged > 0 || tree_purged > 0 || text_purged > 0 || sparse_purged > 0 {
            tracing::debug!(
                vector_purged,
                tree_purged,
                text_purged,
                sparse_purged,
                "index version purge"
            );
        }
        Ok(())
    }

    /// Purge the ended vector nodes of every collection that is not
    /// bitemporal at the snapshot horizon, as a flush does.
    ///
    /// Returns the number of ended node versions dropped. Their nodes stay
    /// soft-deleted until a compaction removes them.
    pub(crate) async fn purge_vector_versions(&self) -> NodeDbResult<usize> {
        let keys = self.vector_state.node_spans.lock_or_recover().index_keys();
        let collections = self
            .history_keepers(keys.iter().map(|key| key.collection()))
            .await?;
        let purges = |name: &str| collections.get(name).is_some_and(|keeps| !keeps);
        let horizon = self.fts_state.commits.snapshots.horizon();
        Ok(self.purge_vector_spans(&keys, &purges, horizon))
    }

    /// Whether each named collection keeps its history: it is bitemporal.
    async fn history_keepers<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
    ) -> NodeDbResult<HashMap<String, bool>> {
        let mut collections: HashMap<String, bool> = HashMap::new();
        for name in names {
            if !collections.contains_key(name) {
                let keeps = collection_is_bitemporal(
                    self.storage.as_ref(),
                    &self.strict,
                    &self.columnar,
                    name,
                )
                .await
                .map_err(NodeDbError::from)?;
                collections.insert(name.to_owned(), keeps);
            }
        }
        Ok(collections)
    }

    /// Purge the spans of `keys` whose collection `purges` names, below `horizon`.
    fn purge_vector_spans(
        &self,
        keys: &[crate::engine::vector::VectorIndexKey],
        purges: &dyn Fn(&str) -> bool,
        horizon: i64,
    ) -> usize {
        let mut purged = 0;
        let mut changed = Vec::new();
        {
            let mut spans = self.vector_state.node_spans.lock_or_recover();
            for key in keys.iter().filter(|k| purges(k.collection())) {
                let count = spans.purge_below(key, horizon);
                purged += count;
                if count != 0 {
                    changed.push(key.clone());
                }
            }
        }
        for key in changed {
            crate::engine::vector::durable::mark_graph_changed(&self.vector_state, &key);
        }
        purged
    }

    /// Run one maintenance pass over every columnar collection, each commit under `permit`.
    pub(super) async fn maintain_columnar(&self, permit: &TextMutationPermit) -> NodeDbResult<()> {
        for name in self.columnar.collection_names()? {
            let outcome = self
                .columnar
                .maintain_admitted(&name, Some(permit))
                .await
                .map_err(NodeDbError::from)?;
            if outcome.purged > 0 || outcome.compacted > 0 {
                tracing::debug!(
                    collection = %name,
                    flushed = outcome.flushed,
                    purged = outcome.purged,
                    compacted = outcome.compacted,
                    "columnar version purge"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "versions_tests.rs"]
mod tests;
