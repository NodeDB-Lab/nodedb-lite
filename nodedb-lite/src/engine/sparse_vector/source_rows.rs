// SPDX-License-Identifier: Apache-2.0

//! The keys of the stored sparse source rows, held in memory.
//!
//! A document write removes the source rows of its document in its batch.
//! This set names those rows without a storage scan. Every change to it
//! runs under write admission, after the batch that changes the rows
//! commits, so it matches the stored rows between commits.

use std::collections::{BTreeSet, HashMap};

use super::key::SparseIndexKey;

/// The normalized fields with a source row, by collection, then document.
#[derive(Default)]
pub(crate) struct SourceRows {
    rows: HashMap<String, HashMap<String, BTreeSet<String>>>,
}

impl SourceRows {
    /// Record the source row of index `key` for `doc_id`.
    pub(crate) fn insert(&mut self, key: &SparseIndexKey, doc_id: &str) {
        self.rows
            .entry(key.collection().to_owned())
            .or_default()
            .entry(doc_id.to_owned())
            .or_default()
            .insert(key.field().to_owned());
    }

    /// The index of every source row of `doc_id` in `collection`.
    pub(crate) fn keys_of(&self, collection: &str, doc_id: &str) -> Vec<SparseIndexKey> {
        self.rows
            .get(collection)
            .and_then(|documents| documents.get(doc_id))
            .map(|fields| {
                fields
                    .iter()
                    .map(|field| SparseIndexKey::new(collection, field))
                    .collect()
            })
            .unwrap_or_default()
    }

    /// Forget every source row of `doc_id` in `collection`.
    pub(crate) fn remove_document(&mut self, collection: &str, doc_id: &str) {
        if let Some(documents) = self.rows.get_mut(collection) {
            documents.remove(doc_id);
            if documents.is_empty() {
                self.rows.remove(collection);
            }
        }
    }

    /// Forget every source row of `collection`. Returns its rows.
    pub(crate) fn remove_collection(
        &mut self,
        collection: &str,
    ) -> Option<HashMap<String, BTreeSet<String>>> {
        self.rows.remove(collection)
    }

    /// Forget every source row.
    pub(crate) fn clear(&mut self) {
        self.rows.clear();
    }

    /// Whether no source row is recorded.
    #[cfg(test)]
    pub(crate) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rows_are_scoped_by_collection_and_document() {
        let mut rows = SourceRows::default();
        rows.insert(&SparseIndexKey::new("c", "a"), "d");
        rows.insert(&SparseIndexKey::new("c", ""), "d");
        rows.insert(&SparseIndexKey::new("c", "a"), "e");
        rows.insert(&SparseIndexKey::new("other", "a"), "d");
        assert_eq!(
            rows.keys_of("c", "d"),
            vec![
                SparseIndexKey::new("c", "_sparse"),
                SparseIndexKey::new("c", "a")
            ]
        );
        rows.remove_document("c", "d");
        assert!(rows.keys_of("c", "d").is_empty());
        assert_eq!(rows.keys_of("c", "e").len(), 1);
        rows.remove_collection("c");
        assert!(rows.keys_of("c", "e").is_empty());
        assert_eq!(rows.keys_of("other", "d").len(), 1);
        rows.clear();
        assert!(rows.is_empty());
    }
}
