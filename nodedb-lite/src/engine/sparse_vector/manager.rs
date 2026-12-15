// SPDX-License-Identifier: Apache-2.0

//! Per-`(collection, field)` sparse inverted index manager for Lite.
//!
//! Mirrors the FTS manager's shape: one index per named field, keyed
//! by explicit collection and field identities, maintained on document write and
//! delete. Source commits and flushes persist their checkpoint blobs.

use std::collections::{HashMap, HashSet};

use nodedb_types::SparseVector;
use nodedb_types::Value;

use super::index::{SparseHit, SparseInvertedIndex};
use super::key::SparseIndexKey;
use super::source_rows::SourceRows;

/// Manages sparse inverted indexes for every `(collection, field)` pair.
pub struct SparseVectorManager {
    pub(super) indices: HashMap<SparseIndexKey, SparseInvertedIndex>,
    /// The keys of the stored public source rows.
    pub(super) sources: SourceRows,
    /// The collections a prepared clear empties, with the number of
    /// prepared clears of each.
    pub(super) clearing: HashMap<String, usize>,
    pub(super) dirty_indexes: HashSet<SparseIndexKey>,
    pub(super) removed_indexes: HashSet<SparseIndexKey>,
    pub(super) epoch: u64,
    pub(super) needs_complete: bool,
}

impl Default for SparseVectorManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SparseVectorManager {
    /// Create an empty manager.
    pub fn new() -> Self {
        Self {
            indices: HashMap::new(),
            sources: SourceRows::default(),
            clearing: HashMap::new(),
            dirty_indexes: HashSet::new(),
            removed_indexes: HashSet::new(),
            epoch: 0,
            needs_complete: false,
        }
    }

    /// Address one collection and normalized sparse field.
    pub fn index_key(collection: &str, field: &str) -> SparseIndexKey {
        SparseIndexKey::new(collection, field)
    }

    /// Whether no collection has any sparse index.
    pub fn is_empty(&self) -> bool {
        self.indices.values().all(SparseInvertedIndex::is_empty)
    }

    /// Number of live indexes.
    pub fn index_count(&self) -> usize {
        self.indices.len()
    }

    /// Insert or replace `doc_id`'s sparse vector for `(collection, field)`.
    pub fn index_document(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        vector: &SparseVector,
    ) {
        self.index_document_at(collection, field, doc_id, vector, super::index::UNVERSIONED);
    }

    /// Insert or replace `doc_id`'s sparse vector for `(collection, field)` at `ordinal`.
    pub fn index_document_at(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        vector: &SparseVector,
        ordinal: i64,
    ) {
        let key = Self::index_key(collection, field);
        self.indices
            .entry(key.clone())
            .or_default()
            .insert_at(doc_id, vector, ordinal);
        self.mark_dirty(key);
    }

    /// Remove `doc_id` from one `(collection, field)` index.
    ///
    /// Returns `true` when the document was present.
    pub fn remove_document(&mut self, collection: &str, field: &str, doc_id: &str) -> bool {
        self.remove_document_at(collection, field, doc_id, super::index::UNVERSIONED)
    }

    /// Remove `doc_id` from one `(collection, field)` index at `ordinal`.
    pub fn remove_document_at(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        ordinal: i64,
    ) -> bool {
        let key = Self::index_key(collection, field);
        let deleted = match self.indices.get_mut(&key) {
            Some(index) => index.delete_at(doc_id, ordinal),
            None => false,
        };
        if deleted {
            self.mark_dirty(key);
        }
        deleted
    }

    /// Remove `doc_id` from every sparse index belonging to `collection`.
    ///
    /// Used by the document-delete path, which knows the collection and the
    /// document ID but not which fields carried sparse vectors.
    pub fn remove_document_all_fields(&mut self, collection: &str, doc_id: &str) -> usize {
        let mut removed = 0usize;
        let mut dirty = Vec::new();
        for (key, index) in self.indices.iter_mut() {
            if key.collection() == collection && index.delete(doc_id) {
                removed += 1;
                dirty.push(key.clone());
            }
        }
        for key in dirty {
            self.mark_dirty(key);
        }
        removed
    }

    /// Remove every sparse index of `collection`, with all its postings.
    /// Returns the number of indexes removed. A collection with none
    /// changes nothing.
    pub fn drop_collection(&mut self, collection: &str) -> usize {
        let removed_keys: Vec<_> = self
            .indices
            .keys()
            .filter(|key| key.collection() == collection)
            .cloned()
            .collect();
        let count = removed_keys.len();
        self.indices.retain(|key, _| key.collection() != collection);
        for key in removed_keys {
            self.mark_removed(key);
        }
        count
    }

    /// Reconcile every sparse index of `collection` against a document's fields.
    ///
    /// String fields that parse as a sparse-vector literal (`'{12: 0.5}'`) are
    /// indexed under their own field name. A field that does not parse is not
    /// an error — it is simply not a sparse column — but the document is then
    /// removed from that field's index so a column that stops holding a sparse
    /// vector cannot leave stale postings behind.
    pub fn index_document_fields(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &HashMap<String, Value>,
    ) {
        let fields = super::prepared::parse_fields(collection, fields);
        self.reconcile_document_fields(collection, doc_id, &fields);
    }

    pub(super) fn reconcile_document_fields(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &[(SparseIndexKey, SparseVector)],
    ) {
        self.reconcile_document_fields_at(collection, doc_id, fields, super::index::UNVERSIONED);
    }

    pub(super) fn reconcile_document_fields_at(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &[(SparseIndexKey, SparseVector)],
        ordinal: i64,
    ) {
        self.reconcile_document_fields_tracked(collection, doc_id, fields, ordinal, true);
    }

    pub(super) fn reconcile_document_fields_tracked(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &[(SparseIndexKey, SparseVector)],
        ordinal: i64,
        mark_dirty: bool,
    ) {
        let indexed_fields: HashSet<_> = fields.iter().map(|(key, _)| key).collect();
        let mut dirty = Vec::new();
        for (key, vector) in fields {
            self.indices
                .entry(key.clone())
                .or_default()
                .insert_at(doc_id, vector, ordinal);
            if mark_dirty {
                dirty.push(key.clone());
            }
        }
        for (key, index) in self.indices.iter_mut() {
            if key.collection() == collection
                && !indexed_fields.contains(key)
                && index.delete_at(doc_id, ordinal)
                && mark_dirty
            {
                dirty.push(key.clone());
            }
        }
        for key in dirty {
            self.mark_dirty(key);
        }
    }

    /// Top-`k` documents for `(collection, field)` by dot product, descending.
    ///
    /// An absent index yields no hits rather than an error — a collection that
    /// has never been written simply has nothing to match.
    pub fn search(
        &self,
        collection: &str,
        field: &str,
        query: &SparseVector,
        top_k: usize,
    ) -> Vec<SparseHit> {
        if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
            if pin.check_collection(collection).is_err() {
                return Vec::new();
            }
            return self.search_at(collection, field, query, top_k, pin.cut().ordinal);
        }
        let key = Self::index_key(collection, field);
        match self.indices.get(&key) {
            Some(index) => index.search(query, top_k),
            None => Vec::new(),
        }
    }

    /// Top-`k` documents visible at ordinal `at` for `(collection, field)`.
    pub fn search_at(
        &self,
        collection: &str,
        field: &str,
        query: &SparseVector,
        top_k: usize,
        at: i64,
    ) -> Vec<SparseHit> {
        let key = Self::index_key(collection, field);
        match self.indices.get(&key) {
            Some(index) => index.search_at(query, top_k, at),
            None => Vec::new(),
        }
    }

    /// Names of collections that own at least one sparse index.
    pub(crate) fn collections(&self) -> HashSet<String> {
        self.indices
            .keys()
            .map(|key| key.collection().to_owned())
            .collect()
    }

    /// Number of retained ended versions in `(collection, field)`.
    pub fn ended_len(&self, collection: &str, field: &str) -> usize {
        self.indices
            .get(&Self::index_key(collection, field))
            .map_or(0, SparseInvertedIndex::ended_len)
    }

    /// Whether any index whose collection matches `purges` retains ended versions.
    pub(crate) fn has_ended_matching(&self, purges: &dyn Fn(&str) -> bool) -> bool {
        self.indices
            .iter()
            .any(|(key, index)| purges(key.collection()) && index.ended_len() > 0)
    }

    /// Drop ended sparse versions below each collection's purge horizon.
    pub(crate) fn purge_versions_below_collections(
        &mut self,
        horizon_of: &dyn Fn(&str) -> Option<i64>,
    ) -> (usize, HashSet<String>) {
        let mut dropped = 0;
        let mut changed = HashSet::new();
        let mut dirty = Vec::new();
        for (key, index) in self.indices.iter_mut() {
            let collection = key.collection();
            if let Some(horizon) = horizon_of(collection) {
                let count = index.purge_versions_below(horizon);
                if count > 0 {
                    dropped += count;
                    changed.insert(collection.to_owned());
                    dirty.push(key.clone());
                }
            }
        }
        for key in dirty {
            self.mark_dirty(key);
        }
        (dropped, changed)
    }

    /// Borrow every index for checkpoint serialization.
    pub fn checkpoint_data(&self) -> &HashMap<SparseIndexKey, SparseInvertedIndex> {
        &self.indices
    }

    /// Install indexes restored from a checkpoint, replacing current state.
    pub fn load_checkpoint(&mut self, indices: HashMap<SparseIndexKey, SparseInvertedIndex>) {
        self.indices = indices;
        self.clear_dirty_after_restore();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sv(entries: &[(u32, f32)]) -> SparseVector {
        SparseVector::from_entries(entries.to_vec()).expect("valid sparse vector")
    }

    #[test]
    fn fields_are_isolated_per_index() {
        let mut mgr = SparseVectorManager::new();
        mgr.index_document("docs", "title_sparse", "d1", &sv(&[(1, 1.0)]));
        mgr.index_document("docs", "body_sparse", "d1", &sv(&[(2, 1.0)]));

        assert_eq!(mgr.index_count(), 2);
        assert!(
            mgr.search("docs", "title_sparse", &sv(&[(2, 1.0)]), 10)
                .is_empty()
        );
        assert_eq!(
            mgr.search("docs", "body_sparse", &sv(&[(2, 1.0)]), 10)
                .len(),
            1
        );
    }

    #[test]
    fn collections_are_isolated() {
        let mut mgr = SparseVectorManager::new();
        mgr.index_document("a", "f", "d1", &sv(&[(1, 1.0)]));
        mgr.index_document("b", "f", "d1", &sv(&[(1, 1.0)]));

        mgr.remove_document_all_fields("a", "d1");
        assert!(mgr.search("a", "f", &sv(&[(1, 1.0)]), 10).is_empty());
        assert_eq!(mgr.search("b", "f", &sv(&[(1, 1.0)]), 10).len(), 1);
    }

    #[test]
    fn dropping_a_collection_removes_its_indexes_only() {
        let mut mgr = SparseVectorManager::new();
        mgr.index_document("a", "f", "d1", &sv(&[(1, 1.0)]));
        mgr.index_document("a", "g", "d1", &sv(&[(2, 1.0)]));
        mgr.index_document("b", "f", "d1", &sv(&[(1, 1.0)]));

        assert_eq!(mgr.drop_collection("a"), 2);
        assert_eq!(mgr.drop_collection("a"), 0);
        assert!(mgr.search("a", "f", &sv(&[(1, 1.0)]), 10).is_empty());
        assert_eq!(mgr.search("b", "f", &sv(&[(1, 1.0)]), 10).len(), 1);
    }

    #[test]
    fn missing_index_returns_no_hits() {
        let mgr = SparseVectorManager::new();
        assert!(mgr.search("nope", "f", &sv(&[(1, 1.0)]), 10).is_empty());
    }

    #[test]
    fn non_sparse_string_fields_are_skipped() {
        let mut mgr = SparseVectorManager::new();
        let mut fields = HashMap::new();
        fields.insert("title".to_string(), Value::String("hello world".into()));
        fields.insert("n".to_string(), Value::Integer(3));
        fields.insert("emb".to_string(), Value::String("{1: 0.5}".into()));

        mgr.index_document_fields("docs", "d1", &fields);

        assert_eq!(mgr.index_count(), 1);
        assert_eq!(mgr.search("docs", "emb", &sv(&[(1, 1.0)]), 10).len(), 1);
    }

    #[test]
    fn field_that_stops_being_sparse_is_unindexed() {
        let mut mgr = SparseVectorManager::new();
        let mut fields = HashMap::new();
        fields.insert("emb".to_string(), Value::String("{1: 0.5}".into()));
        mgr.index_document_fields("docs", "d1", &fields);

        fields.insert("emb".to_string(), Value::String("plain text".into()));
        mgr.index_document_fields("docs", "d1", &fields);

        assert!(mgr.search("docs", "emb", &sv(&[(1, 1.0)]), 10).is_empty());
    }

    #[test]
    fn remove_document_reports_presence() {
        let mut mgr = SparseVectorManager::new();
        mgr.index_document("docs", "emb", "d1", &sv(&[(1, 1.0)]));
        assert!(mgr.remove_document("docs", "emb", "d1"));
        assert!(!mgr.remove_document("docs", "emb", "d1"));
    }

    #[test]
    fn colon_pairs_keep_exact_collection_ownership_during_reconciliation() {
        let mut manager = SparseVectorManager::new();
        manager.index_document("a", "b:c", "same", &sv(&[(1, 1.0)]));
        manager.index_document("a:b", "c", "same", &sv(&[(2, 1.0)]));
        manager.index_document_fields("a", "same", &HashMap::new());
        assert!(manager.search("a", "b:c", &sv(&[(1, 1.0)]), 10).is_empty());
        assert_eq!(manager.search("a:b", "c", &sv(&[(2, 1.0)]), 10).len(), 1);
        manager.index_document("a", "b:c", "same", &sv(&[(1, 1.0)]));
        assert_eq!(manager.remove_document_all_fields("a", "same"), 1);
        assert_eq!(manager.search("a:b", "c", &sv(&[(2, 1.0)]), 10).len(), 1);
    }

    #[test]
    fn explicit_default_field_wins_over_empty_alias_in_both_insertion_orders() {
        for reversed in [false, true] {
            let mut manager = SparseVectorManager::new();
            let mut pairs = [("", "{1: 1}"), ("_sparse", "{2: 1}")];
            if reversed {
                pairs.reverse();
            }
            let fields = pairs
                .into_iter()
                .map(|(field, value)| (field.to_owned(), Value::String(value.to_owned())))
                .collect();
            manager.index_document_fields("docs", "same", &fields);
            assert!(manager.search("docs", "", &sv(&[(1, 1.0)]), 10).is_empty());
            assert_eq!(
                manager
                    .search("docs", "_sparse", &sv(&[(2, 1.0)]), 10)
                    .len(),
                1
            );
            let fields = HashMap::from([
                ("".into(), Value::String("{1: 1}".into())),
                ("_sparse".into(), Value::Null),
            ]);
            manager.index_document_fields("docs", "same", &fields);
            assert!(manager.search("docs", "", &sv(&[(1, 1.0)]), 10).is_empty());
            assert!(
                manager
                    .search("docs", "_sparse", &sv(&[(2, 1.0)]), 10)
                    .is_empty()
            );
            manager.index_document("docs", "", "direct", &sv(&[(3, 1.0)]));
            assert_eq!(
                manager
                    .search("docs", "_sparse", &sv(&[(3, 1.0)]), 10)
                    .len(),
                1
            );
        }
    }
}
