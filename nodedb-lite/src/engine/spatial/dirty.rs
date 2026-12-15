// SPDX-License-Identifier: Apache-2.0

//! Dirty-tree tracking, epoch fencing, and selective checkpoint capture for
//! [`SpatialIndexManager`].

use std::collections::{HashMap, HashSet};

use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::index::SpatialIndexManager;

/// Captured dirty spatial artifacts for Phase 2 storage I/O and Phase 3 commit.
pub(crate) struct SpatialFlushCapture {
    pub(crate) dirty_checkpoints: Vec<(String, String, Vec<u8>)>,
    pub(crate) docmaps: HashMap<(String, String), Vec<(String, u64)>>,
    pub(crate) removed_trees: Vec<(String, String)>,
    pub(crate) catalog: Option<Vec<(String, String)>>,
    pub(crate) next_id: Option<u64>,
    pub(crate) needs_complete: bool,
    pub(crate) epoch: u64,
}

impl SpatialIndexManager {
    /// Whether any R-tree, catalog, entry counter, or trust marker awaits flush.
    pub(crate) fn is_dirty(&self) -> bool {
        !self.dirty_trees.is_empty()
            || !self.removed_trees.is_empty()
            || self.catalog_dirty
            || self.next_id_dirty
            || self.needs_complete
    }

    pub(crate) fn set_needs_complete(&mut self, needs: bool) {
        self.needs_complete = needs;
    }

    pub(super) fn mark_tree_dirty(
        &mut self,
        key: (String, String),
        is_new: bool,
        next_id_changed: bool,
    ) {
        self.removed_trees.remove(&key);
        self.dirty_trees.insert(key);
        if is_new {
            self.catalog_dirty = true;
        }
        if next_id_changed {
            self.next_id_dirty = true;
        }
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// Mark trees rebuilt at open, recording any previously present trees that vanished.
    pub(crate) fn finish_open_rebuild(&mut self, prior_keys: HashSet<(String, String)>) {
        if prior_keys.is_empty() && self.indices.is_empty() {
            return;
        }
        for key in &prior_keys {
            if !self.indices.contains_key(key) {
                self.dirty_trees.remove(key);
                self.removed_trees.insert(key.clone());
            }
        }
        for key in self.indices.keys() {
            self.removed_trees.remove(key);
            self.dirty_trees.insert(key.clone());
        }
        self.catalog_dirty = true;
        self.next_id_dirty = true;
        self.needs_complete = true;
        self.epoch = self.epoch.wrapping_add(1);
    }

    /// Capture only dirty spatial trees and metadata for Phase 2 I/O.
    pub(crate) fn capture_selective_flush(&self) -> NodeDbResult<Option<SpatialFlushCapture>> {
        if !self.is_dirty() {
            return Ok(None);
        }
        let mut dirty_keys: Vec<_> = self.dirty_trees.iter().cloned().collect();
        dirty_keys.sort_unstable();
        let mut dirty_checkpoints = Vec::with_capacity(dirty_keys.len());
        let mut docmaps: HashMap<(String, String), Vec<(String, u64)>> =
            HashMap::with_capacity(dirty_keys.len());
        for (collection, field) in &dirty_keys {
            let key = (collection.clone(), field.clone());
            if let Some(tree) = self.indices.get(&key) {
                let bytes = tree.checkpoint_to_bytes(None).map_err(|error| {
                    NodeDbError::storage(format!(
                        "spatial checkpoint serialization for {collection:?}.{field:?}: {error}"
                    ))
                })?;
                dirty_checkpoints.push((collection.clone(), field.clone(), bytes));
                docmaps.insert(key, Vec::new());
            }
        }
        for ((collection, field, doc_id), &entry) in &self.doc_to_entry {
            let owner = (collection.clone(), field.clone());
            if let Some(pairs) = docmaps.get_mut(&owner) {
                pairs.push((doc_id.clone(), entry));
            }
        }
        for pairs in docmaps.values_mut() {
            pairs.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        }
        let mut removed_trees: Vec<_> = self.removed_trees.iter().cloned().collect();
        removed_trees.sort_unstable();
        let catalog = self.catalog_dirty.then(|| {
            let mut keys: Vec<_> = self.indices.keys().cloned().collect();
            keys.sort_unstable();
            keys
        });
        let next_id = self.next_id_dirty.then_some(self.next_id);
        let needs_complete = self.needs_complete
            || !dirty_checkpoints.is_empty()
            || !removed_trees.is_empty()
            || catalog.is_some()
            || next_id.is_some();
        Ok(Some(SpatialFlushCapture {
            dirty_checkpoints,
            docmaps,
            removed_trees,
            catalog,
            next_id,
            needs_complete,
            epoch: self.epoch,
        }))
    }

    /// Epoch-fenced Phase 3 commit. Returns `true` iff no concurrent spatial write
    /// landed after Phase 1 capture.
    pub(crate) fn commit_selective_flush(
        &mut self,
        captured_epoch: u64,
        mark_complete: bool,
    ) -> bool {
        if self.epoch != captured_epoch {
            return false;
        }
        self.dirty_trees.clear();
        self.removed_trees.clear();
        self.catalog_dirty = false;
        self.next_id_dirty = false;
        if mark_complete {
            self.needs_complete = false;
        }
        true
    }

    /// Clear `needs_complete` after durable complete-marker commit if no spatial
    /// mutation landed since Phase 1 capture.
    pub(crate) fn clear_needs_complete_if_epoch(&mut self, captured_epoch: u64) {
        if self.epoch == captured_epoch {
            self.needs_complete = false;
        }
    }
}
