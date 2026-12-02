// SPDX-License-Identifier: Apache-2.0

//! Bidirectional binding between HNSW node ids and document ids.
//!
//! Each structured collection/field identity owns independent node bindings.
//! Both directions live behind one type, so callers cannot update one side alone.

use std::collections::HashMap;

/// The node ↔ document bindings of one HNSW index.
#[derive(Debug, Default, Clone)]
pub struct IndexIdMap {
    by_node: HashMap<u32, String>,
    by_doc: HashMap<String, u32>,
}

impl IndexIdMap {
    /// Bind `doc_id` to `node`. Returns the node `doc_id` was bound to before,
    /// when that was a different node: the caller tombstones it. A document
    /// previously bound to `node` loses its binding.
    pub fn bind(&mut self, doc_id: &str, node: u32) -> Option<u32> {
        if let Some(prev_doc) = self.by_node.insert(node, doc_id.to_owned())
            && prev_doc != doc_id
            && self.by_doc.get(&prev_doc) == Some(&node)
        {
            self.by_doc.remove(&prev_doc);
        }
        match self.by_doc.insert(doc_id.to_owned(), node) {
            Some(old) if old != node => {
                self.by_node.remove(&old);
                Some(old)
            }
            _ => None,
        }
    }

    /// The node bound to `doc_id`.
    pub fn node(&self, doc_id: &str) -> Option<u32> {
        self.by_doc.get(doc_id).copied()
    }

    /// The document bound to `node`.
    pub fn doc_id(&self, node: u32) -> Option<&str> {
        self.by_node.get(&node).map(String::as_str)
    }

    /// Remove the binding of `doc_id`. Returns its node.
    pub fn unbind_doc(&mut self, doc_id: &str) -> Option<u32> {
        let node = self.by_doc.remove(doc_id)?;
        self.by_node.remove(&node);
        Some(node)
    }

    /// Remove the binding of `node`. Returns its document id.
    pub fn unbind_node(&mut self, node: u32) -> Option<String> {
        let doc_id = self.by_node.remove(&node)?;
        self.by_doc.remove(&doc_id);
        Some(doc_id)
    }

    /// Number of bound documents.
    pub fn len(&self) -> usize {
        self.by_doc.len()
    }

    pub fn is_empty(&self) -> bool {
        self.by_doc.is_empty()
    }

    pub(crate) fn memory_usage_bytes(&self) -> usize {
        self.by_node.capacity() * (std::mem::size_of::<(u32, String)>() + 1)
            + self.by_doc.capacity() * (std::mem::size_of::<(String, u32)>() + 1)
            + self.by_node.values().map(String::capacity).sum::<usize>()
            + self.by_doc.keys().map(String::capacity).sum::<usize>()
    }

    /// Every `(doc_id, node)` binding, in no fixed order.
    pub fn iter(&self) -> impl Iterator<Item = (&str, u32)> {
        self.by_doc.iter().map(|(doc, node)| (doc.as_str(), *node))
    }

    /// The bindings renumbered by a compaction map: `map[old]` is the new
    /// node, or `u32::MAX` for a removed node. A binding to a removed node
    /// or to a node past the map drops.
    pub(crate) fn remapped(&self, map: &[u32]) -> Self {
        let mut out = Self::default();
        for (doc_id, &node) in &self.by_doc {
            if let Some(&new) = map.get(node as usize)
                && new != u32::MAX
            {
                out.bind(doc_id, new);
            }
        }
        out
    }
}

/// The node ↔ document bindings of every HNSW index, keyed by index key.
#[derive(Debug, Default, Clone)]
pub struct VectorIdMap {
    indexes: HashMap<crate::engine::vector::VectorIndexKey, IndexIdMap>,
}

/// The vectors attached to one document id of one collection.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct AttachedVectors {
    /// The base vector, in index `"{collection}"`.
    pub base: bool,
    /// The named vectors' field names, in indexes `"{collection}:{field}"`,
    /// sorted.
    pub named: Vec<String>,
}

impl AttachedVectors {
    /// Whether any vector is attached.
    pub fn any(&self) -> bool {
        self.base || !self.named.is_empty()
    }
}

/// One persisted binding: `("{index_key}:{node}", doc_id, node)`.
pub type PersistedIdEntry = (crate::engine::vector::VectorIndexKey, String, u32);

impl VectorIdMap {
    pub fn new() -> Self {
        Self::default()
    }

    /// The bindings of `index_key`, when it has any.
    pub fn index(&self, index_key: &crate::engine::vector::VectorIndexKey) -> Option<&IndexIdMap> {
        self.indexes.get(index_key)
    }

    /// Bind `doc_id` to `node` in `index_key`. Returns the node `doc_id` was
    /// bound to before, when different: the caller tombstones it.
    pub fn bind(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
        doc_id: &str,
        node: u32,
    ) -> Option<u32> {
        self.indexes
            .entry(index_key.to_owned())
            .or_default()
            .bind(doc_id, node)
    }

    /// The node bound to `doc_id` in `index_key`.
    pub fn node(
        &self,
        index_key: &crate::engine::vector::VectorIndexKey,
        doc_id: &str,
    ) -> Option<u32> {
        self.indexes.get(index_key)?.node(doc_id)
    }

    /// The document bound to `node` in `index_key`.
    pub fn doc_id(
        &self,
        index_key: &crate::engine::vector::VectorIndexKey,
        node: u32,
    ) -> Option<&str> {
        self.indexes.get(index_key)?.doc_id(node)
    }

    /// Remove the binding of `doc_id` in `index_key`. Returns its node.
    pub fn unbind_doc(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
        doc_id: &str,
    ) -> Option<u32> {
        let ids = self.indexes.get_mut(index_key)?;
        let node = ids.unbind_doc(doc_id);
        if ids.is_empty() {
            self.indexes.remove(index_key);
        }
        node
    }

    /// Remove the binding of `node` in `index_key`. Returns its document id.
    pub fn unbind_node(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
        node: u32,
    ) -> Option<String> {
        let ids = self.indexes.get_mut(index_key)?;
        let doc_id = ids.unbind_node(node);
        if ids.is_empty() {
            self.indexes.remove(index_key);
        }
        doc_id
    }

    /// The vectors bound to `doc_id` across the base index `collection` and
    /// its named indexes `"{collection}:{field}"`.
    pub fn attached_vectors(&self, collection: &str, doc_id: &str) -> AttachedVectors {
        let mut attached = AttachedVectors::default();
        for (index_key, ids) in &self.indexes {
            if ids.node(doc_id).is_none() {
                continue;
            }
            if index_key.collection() != collection {
                continue;
            }
            if index_key.field().is_empty() {
                attached.base = true;
            } else {
                attached.named.push(index_key.field().to_owned());
            }
        }
        attached.named.sort();
        attached
    }

    /// Remove every binding of `index_key`.
    pub fn remove_index(&mut self, index_key: &crate::engine::vector::VectorIndexKey) {
        self.indexes.remove(index_key);
    }

    /// Replace every binding of `index_key` with `ids`.
    pub fn replace_index(
        &mut self,
        index_key: &crate::engine::vector::VectorIndexKey,
        ids: IndexIdMap,
    ) {
        if ids.is_empty() {
            self.indexes.remove(index_key);
        } else {
            self.indexes.insert(index_key.to_owned(), ids);
        }
    }

    /// Total bindings across every index.
    pub fn len(&self) -> usize {
        self.indexes.values().map(IndexIdMap::len).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.indexes.is_empty()
    }

    /// The persisted layout: one `("{index_key}:{node}", doc_id, node)` per
    /// binding.
    pub fn to_entries(&self) -> Vec<PersistedIdEntry> {
        let mut out = Vec::with_capacity(self.len());
        for (index_key, ids) in &self.indexes {
            for (doc_id, node) in ids.iter() {
                out.push((index_key.clone(), doc_id.to_owned(), node));
            }
        }
        out
    }

    /// Rebuild exact index bindings. Higher node ids replace earlier bindings.
    pub fn from_entries(
        entries: Vec<PersistedIdEntry>,
    ) -> (Self, Vec<(crate::engine::vector::VectorIndexKey, u32)>) {
        let mut parsed = entries;
        parsed.sort_by_key(|(_, _, node)| *node);
        let mut map = Self::new();
        let mut displaced = Vec::new();
        for (index_key, doc_id, node) in parsed {
            if let Some(old) = map.bind(&index_key, &doc_id, node) {
                displaced.push((index_key, old));
            }
        }
        (map, displaced)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::vector::VectorIndexKey;
    fn base(name: &str) -> VectorIndexKey {
        VectorIndexKey::new(name, "")
    }

    #[test]
    fn rebinding_a_document_returns_the_displaced_node() {
        let mut map = VectorIdMap::new();
        assert_eq!(map.bind(&base("c"), "a", 0), None);
        assert_eq!(map.bind(&base("c"), "a", 1), Some(0));
        assert_eq!(map.node(&base("c"), "a"), Some(1));
        assert_eq!(map.doc_id(&base("c"), 0), None);
        assert_eq!(map.doc_id(&base("c"), 1), Some("a"));
        assert_eq!(map.len(), 1);
    }

    #[test]
    fn indexes_with_shared_prefixes_stay_separate() {
        let mut map = VectorIdMap::new();
        map.bind(&base("chat"), "a", 0);
        map.bind(&base("chat2"), "b", 0);
        map.bind(&VectorIndexKey::new("chat", "emb"), "c", 0);
        assert_eq!(map.doc_id(&base("chat"), 0), Some("a"));
        assert_eq!(map.index(&base("chat")).map(IndexIdMap::len), Some(1));
        map.remove_index(&base("chat"));
        assert_eq!(map.doc_id(&base("chat2"), 0), Some("b"));
        assert_eq!(
            map.doc_id(&VectorIndexKey::new("chat", "emb"), 0),
            Some("c")
        );
    }

    #[test]
    fn unbind_removes_both_directions() {
        let mut map = VectorIdMap::new();
        map.bind(&base("c"), "a", 3);
        assert_eq!(map.unbind_doc(&base("c"), "a"), Some(3));
        assert_eq!(map.doc_id(&base("c"), 3), None);
        map.bind(&base("c"), "b", 4);
        assert_eq!(map.unbind_node(&base("c"), 4), Some("b".to_owned()));
        assert_eq!(map.node(&base("c"), "b"), None);
        assert!(map.is_empty());
    }

    #[test]
    fn persisted_entries_round_trip_named_keys() {
        let mut map = VectorIdMap::new();
        map.bind(&base("chat"), "x:1", 0);
        map.bind(&VectorIndexKey::new("chat", "emb"), "y", 7);
        let (restored, displaced) = VectorIdMap::from_entries(map.to_entries());
        assert!(displaced.is_empty());
        assert_eq!(restored.doc_id(&base("chat"), 0), Some("x:1"));
        assert_eq!(
            restored.doc_id(&VectorIndexKey::new("chat", "emb"), 7),
            Some("y")
        );
    }

    #[test]
    fn attached_vectors_cover_base_and_named_indexes_only() {
        let mut map = VectorIdMap::new();
        map.bind(&base("chat"), "a", 0);
        map.bind(&VectorIndexKey::new("chat", "emb"), "a", 0);
        map.bind(&base("chat2"), "a", 0);
        map.bind(&VectorIndexKey::new("chat", "title"), "b", 0);
        assert_eq!(
            map.attached_vectors("chat", "a"),
            AttachedVectors {
                base: true,
                named: vec!["emb".to_owned()],
            }
        );
        assert!(!map.attached_vectors("chat", "zzz").any());
    }

    #[test]
    fn remapped_bindings_follow_the_map_and_drop_removed_nodes() {
        let mut ids = IndexIdMap::default();
        ids.bind("a", 0);
        ids.bind("b", 2);
        ids.bind("c", 3);
        ids.bind("d", 9);
        let map = [0, u32::MAX, 1, u32::MAX];
        let out = ids.remapped(&map);
        assert_eq!(out.node("a"), Some(0));
        assert_eq!(out.node("b"), Some(1));
        assert_eq!(out.doc_id(1), Some("b"));
        assert_eq!(out.node("c"), None, "node 3 is removed");
        assert_eq!(out.node("d"), None, "node 9 is past the map");
        assert_eq!(out.len(), 2);
    }

    #[test]
    fn persisted_duplicates_keep_the_latest_node() {
        let entries = vec![
            (base("c"), "a".to_owned(), 5),
            (base("c"), "a".to_owned(), 2),
        ];
        let (map, displaced) = VectorIdMap::from_entries(entries);
        assert_eq!(map.node(&base("c"), "a"), Some(5));
        assert_eq!(displaced, vec![(base("c"), 2)]);
    }
}
