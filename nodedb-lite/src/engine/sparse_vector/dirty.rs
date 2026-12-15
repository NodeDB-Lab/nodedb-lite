// SPDX-License-Identifier: Apache-2.0

//! Dirty-index tracking and epoch fencing for selective sparse vector checkpoint flushes.

use nodedb_types::Namespace;
use nodedb_types::error::NodeDbResult;

use super::checkpoint::{serialize_checkpoint_marker, serialize_index_documents};
use super::key::SparseIndexKey;
use super::manager::SparseVectorManager;
use crate::storage::engine::WriteOp;

/// Captured dirty/removed sparse checkpoint ops for Phase 2 storage I/O.
pub(crate) struct SparseFlushCapture {
    pub(crate) ops: Vec<WriteOp>,
    pub(crate) has_public_sources: bool,
    pub(crate) needs_complete: bool,
    pub(crate) epoch: u64,
}

impl SparseVectorManager {
    /// Whether any sparse index, removal, public source row, or trust marker awaits flush.
    pub(crate) fn is_dirty(&self) -> bool {
        !self.dirty_indexes.is_empty()
            || !self.removed_indexes.is_empty()
            || self.needs_complete
            || !self.sources.is_empty()
    }

    pub(crate) fn set_needs_complete(&mut self, needs: bool) {
        self.needs_complete = needs;
    }

    pub(super) fn mark_dirty(&mut self, key: SparseIndexKey) {
        self.removed_indexes.remove(&key);
        self.dirty_indexes.insert(key);
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub(super) fn mark_removed(&mut self, key: SparseIndexKey) {
        self.dirty_indexes.remove(&key);
        self.removed_indexes.insert(key);
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub(crate) fn clear_dirty_after_restore(&mut self) {
        self.dirty_indexes.clear();
        self.removed_indexes.clear();
        self.needs_complete = false;
    }

    /// Capture only dirty/removed sparse index blobs for Phase 2 I/O.
    pub(crate) fn capture_selective_flush(&self) -> NodeDbResult<Option<SparseFlushCapture>> {
        if !self.is_dirty() {
            return Ok(None);
        }
        let mut ops = Vec::new();
        if !self.dirty_indexes.is_empty() {
            ops.push(serialize_checkpoint_marker());
        }
        let mut dirty: Vec<_> = self.dirty_indexes.iter().cloned().collect();
        dirty.sort();
        for key in &dirty {
            if let Some(index) = self.indices.get(key) {
                ops.push(serialize_index_documents(key, &index.documents())?);
            }
        }
        let mut removed: Vec<_> = self.removed_indexes.iter().cloned().collect();
        removed.sort();
        for key in &removed {
            if !self.indices.contains_key(key) {
                let storage_key = key.documents_key()?;
                ops.push(WriteOp::Delete {
                    ns: Namespace::Vector,
                    key: storage_key,
                });
            }
        }
        Ok(Some(SparseFlushCapture {
            ops,
            has_public_sources: !self.sources.is_empty(),
            needs_complete: self.needs_complete
                || !dirty.is_empty()
                || !removed.is_empty()
                || !self.sources.is_empty(),
            epoch: self.epoch,
        }))
    }

    /// Epoch-fenced Phase 3 commit. Returns `true` iff no sparse mutation landed
    /// between Phase 1 capture and Phase 3 commit.
    pub(crate) fn commit_selective_flush(
        &mut self,
        captured_epoch: u64,
        mark_complete: bool,
    ) -> bool {
        if self.epoch != captured_epoch {
            return false;
        }
        self.dirty_indexes.clear();
        self.removed_indexes.clear();
        if mark_complete {
            self.needs_complete = false;
            self.sources.clear();
        }
        true
    }

    /// Clear `needs_complete` and tracked public source keys after durable source
    /// deletion and complete-marker commit if no sparse mutation landed since Phase 1.
    pub(crate) fn clear_complete_if_epoch(&mut self, captured_epoch: u64) {
        if self.epoch == captured_epoch {
            self.needs_complete = false;
            self.sources.clear();
        }
    }
}
