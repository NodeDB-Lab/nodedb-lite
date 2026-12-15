// SPDX-License-Identifier: Apache-2.0

//! Live-index changes of public sparse writes and collection clears.

use nodedb_types::SparseVector;

use std::collections::{BTreeSet, HashMap};

use super::index::SparseInvertedIndex;
use super::key::SparseIndexKey;
use super::manager::SparseVectorManager;
use super::source::StoredSparseSource;

/// The indexes and source rows one collection clear removes.
pub(super) struct ClearedSparse {
    _indices: Vec<SparseInvertedIndex>,
    _sources: Option<HashMap<String, BTreeSet<String>>>,
}

impl SparseVectorManager {
    /// Whether index `key` holds `doc_id`.
    pub(crate) fn holds(&self, key: &SparseIndexKey, doc_id: &str) -> bool {
        self.indices
            .get(key)
            .is_some_and(|index| index.contains_document(doc_id))
    }

    /// Apply one committed public write: `vector` replaces the entry of
    /// `doc_id` in index `key`, and `None` removes it. The source row it
    /// committed is recorded.
    pub(crate) fn apply_public(
        &mut self,
        key: &SparseIndexKey,
        doc_id: &str,
        vector: Option<&SparseVector>,
    ) {
        self.apply_public_at(key, doc_id, vector, super::index::UNVERSIONED);
    }

    /// [`Self::apply_public`] stamped at `ordinal`.
    pub(crate) fn apply_public_at(
        &mut self,
        key: &SparseIndexKey,
        doc_id: &str,
        vector: Option<&SparseVector>,
        ordinal: i64,
    ) {
        let changed = match vector {
            Some(vector) => {
                self.indices
                    .entry(key.clone())
                    .or_default()
                    .insert_at(doc_id, vector, ordinal);
                true
            }
            None => match self.indices.get_mut(key) {
                Some(index) => index.delete_at(doc_id, ordinal),
                None => false,
            },
        };
        if changed {
            self.mark_dirty(key.clone());
        }
        self.set_needs_complete(true);
        self.sources.insert(key, doc_id);
    }

    /// Apply stored source rows over the loaded indexes, in key order.
    pub(crate) fn apply_sources(&mut self, rows: Vec<StoredSparseSource>) {
        for row in rows {
            self.apply_public(&row.key, &row.doc_id, row.vector.as_ref());
        }
    }

    /// Forget every recorded source row. The flush that removes them all
    /// calls it once its batch commits.
    pub(crate) fn clear_sources(&mut self) {
        self.sources.clear();
    }

    /// Whether any source row is recorded.
    #[cfg(test)]
    pub(crate) fn has_sources(&self) -> bool {
        !self.sources.is_empty()
    }

    /// Whether `collection` has an index.
    pub(crate) fn has_collection(&self, collection: &str) -> bool {
        self.indices
            .keys()
            .any(|key| key.collection() == collection)
    }

    /// Mark `collection` as emptied by a prepared clear. A document change
    /// of the collection prepared meanwhile keeps none of its entries.
    pub(crate) fn begin_clear(&mut self, collection: &str) {
        let count = self.clearing.entry(collection.to_owned()).or_default();
        *count = count.saturating_add(1);
    }

    /// End one prepared clear of `collection`.
    pub(crate) fn end_clear(&mut self, collection: &str) {
        if let Some(count) = self.clearing.get_mut(collection) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                self.clearing.remove(collection);
            }
        }
    }

    /// Whether a prepared clear empties `collection`.
    pub(crate) fn is_clearing(&self, collection: &str) -> bool {
        self.clearing.contains_key(collection)
    }

    /// Remove every index of `collection` and forget its source rows.
    /// Returns what it removes, so the caller picks where it drops.
    pub(super) fn clear_collection(&mut self, collection: &str) -> ClearedSparse {
        let indices: Vec<_> = self
            .indices
            .extract_if(|key, _| key.collection() == collection)
            .map(|(_, index)| index)
            .collect();
        let sources = self.sources.remove_collection(collection);
        let had_dirty = self
            .dirty_indexes
            .iter()
            .any(|k| k.collection() == collection);
        let had_removed = self
            .removed_indexes
            .iter()
            .any(|k| k.collection() == collection);
        self.dirty_indexes
            .retain(|key| key.collection() != collection);
        self.removed_indexes
            .retain(|key| key.collection() != collection);
        if !indices.is_empty() || sources.is_some() || had_dirty || had_removed {
            self.epoch = self.epoch.wrapping_add(1);
        }
        ClearedSparse {
            _indices: indices,
            _sources: sources,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn vector(entries: &[(u32, f32)]) -> SparseVector {
        SparseVector::from_entries(entries.to_vec()).unwrap()
    }

    #[test]
    fn public_writes_record_their_source_rows() {
        let mut manager = SparseVectorManager::new();
        let key = SparseIndexKey::new("c", "f");
        manager.apply_public(&key, "a", Some(&vector(&[(1, 1.0)])));
        assert!(manager.holds(&key, "a"));
        manager.apply_public(&key, "a", None);
        assert!(!manager.holds(&key, "a"));
        assert!(manager.has_sources());
        manager.clear_collection("c");
        assert!(!manager.has_sources());
        assert!(!manager.has_collection("c"));
    }

    #[test]
    fn a_clear_lasts_until_its_last_holder_ends() {
        let mut manager = SparseVectorManager::new();
        manager.begin_clear("c");
        manager.begin_clear("c");
        manager.end_clear("c");
        assert!(manager.is_clearing("c"));
        manager.end_clear("c");
        assert!(!manager.is_clearing("c"));
        manager.end_clear("c");
        assert!(!manager.is_clearing("c"));
    }
}
