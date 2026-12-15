// SPDX-License-Identifier: Apache-2.0

//! Dirty-index tracking and epoch fencing for selective FTS checkpoint flushes.

use crate::engine::fts::FtsIndexKey;
use crate::engine::fts::checkpoint::FtsFlushCapture;
use crate::error::LiteError;

use super::registry::FtsCollectionManager;

impl FtsCollectionManager {
    /// Whether any FTS index, surrogate map, catalog, or completeness marker awaits flush.
    pub(crate) fn is_dirty(&self) -> bool {
        !self.dirty_indexes.is_empty()
            || !self.removed_indexes.is_empty()
            || self.surrogates_dirty
            || self.catalog_dirty
            || self.needs_complete
    }

    pub(in crate::engine::fts) fn mark_index_dirty(&mut self, key: FtsIndexKey, is_new: bool) {
        self.removed_indexes.remove(&key);
        self.dirty_indexes.insert(key);
        if is_new {
            self.catalog_dirty = true;
        }
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub(super) fn mark_index_removed(&mut self, key: FtsIndexKey) {
        self.dirty_indexes.remove(&key);
        self.removed_indexes.insert(key);
        self.catalog_dirty = true;
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub(super) fn mark_surrogates_dirty(&mut self) {
        self.surrogates_dirty = true;
        self.epoch = self.epoch.wrapping_add(1);
    }

    pub(crate) fn clear_dirty_after_restore(&mut self) {
        self.dirty_indexes.clear();
        self.removed_indexes.clear();
        self.surrogates_dirty = false;
        self.catalog_dirty = false;
        self.needs_complete = false;
    }

    /// Capture and serialize only dirty FTS indexes/metadata for Phase 2 I/O.
    pub(crate) fn capture_selective_flush(&self) -> Result<Option<FtsFlushCapture>, LiteError> {
        if !self.is_dirty() {
            return Ok(None);
        }
        let mut capture = crate::engine::fts::checkpoint::serialize_fts_selective(
            &self.indices,
            &self.dirty_indexes,
            &self.removed_indexes,
            self.surrogates_dirty
                .then_some((&self.id_to_surrogate, self.next_surrogate)),
            self.catalog_dirty,
        )
        .map_err(|error| LiteError::Storage {
            detail: error.to_string(),
        })?;
        capture.epoch = self.epoch;
        capture.needs_complete = self.needs_complete
            || !self.dirty_indexes.is_empty()
            || !self.removed_indexes.is_empty()
            || self.surrogates_dirty
            || self.catalog_dirty;
        Ok(Some(capture))
    }

    /// Epoch-fenced Phase 3 commit. Returns `true` iff no FTS mutation landed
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
        self.surrogates_dirty = false;
        self.catalog_dirty = false;
        if mark_complete {
            self.needs_complete = false;
        }
        true
    }

    /// Clear `needs_complete` after durable checkpoint-complete commit if no FTS
    /// mutation landed since Phase 1 capture.
    pub(crate) fn clear_needs_complete_if_epoch(&mut self, captured_epoch: u64) {
        if self.epoch == captured_epoch {
            self.needs_complete = false;
        }
    }
}
