// SPDX-License-Identifier: Apache-2.0

//! Write side of [`FtsCollectionManager`]: whole-document, per-field, and
//! schemaless-document indexing, removal, and the Origin surrogate map.

use crate::engine::fts::FtsIndexKey;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use nodedb_fts::backend::FtsBackend;
use nodedb_types::Surrogate;
use nodedb_types::value::Value;

use super::registry::{FtsCollectionManager, fts_err, index_key};
use super::stamp::TextStamp;
use crate::error::LiteError;

/// Every top-level string field of a document, joined by spaces: the text
/// of the whole-document index.
pub fn whole_document_text(fields: &HashMap<String, Value>) -> String {
    super::fields::joined_text(&super::fields::selected_texts(fields, None))
}

impl FtsCollectionManager {
    // ── Schemaless documents ──────────────────────────────────────────────────

    /// Index whole-document text and each top-level string field in separate
    /// scopes, as a write at `stamp`: each replaced text ends there, and each
    /// new text starts there.
    ///
    /// Replaces whatever the document held before. The document is retracted
    /// from every other field index of the collection, so a field it no longer
    /// carries as a string stops matching. A field with an empty name has no
    /// key of its own and is searchable through the whole-document index only.
    ///
    /// Returns the indexed `(field, text)` pairs sorted by field name, without
    /// empty field names. The list is empty when the document holds no
    /// indexable string field.
    pub(crate) fn index_document_fields_at(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &HashMap<String, Value>,
        stamp: TextStamp,
    ) -> Result<Vec<(String, String)>, LiteError> {
        let texts = super::fields::selected_texts(fields, self.declaration_for(collection));
        let text = super::fields::joined_text(&texts);
        let whole = index_key(collection, "");
        self.index_text(collection, &whole, doc_id, &text, stamp)?;

        let mut indexed: HashSet<FtsIndexKey> = HashSet::new();
        let mut pairs = Vec::with_capacity(texts.len());
        for (field, value) in texts {
            if field.is_empty() {
                continue;
            }
            let key = index_key(collection, field);
            self.index_text(collection, &key, doc_id, value, stamp)?;
            indexed.insert(key);
            pairs.push((field.to_owned(), value.to_owned()));
        }

        let system = index_key(collection, "_geohash");
        for key in self.collection_keys(collection) {
            if key != whole && key != system && !indexed.contains(&key) {
                self.retract(collection, &key, doc_id, stamp)?;
            }
        }
        Ok(pairs)
    }

    /// Remove a document from every index of `collection`, the whole-document
    /// index and each per-field index, as a write at `stamp`: each removed
    /// text ends there.
    ///
    /// The id is then released when no index of any collection holds it. A
    /// versioned removal of held text leaves its history, which holds the id
    /// until the purge drops it, so that removal skips the release scan.
    pub(crate) fn remove_document_fields_at(
        &mut self,
        collection: &str,
        doc_id: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        let mut ended = false;
        for key in self.collection_keys(collection) {
            ended |= self.retract(collection, &key, doc_id, stamp)?;
        }
        self.release_unless_ended(doc_id, ended, stamp)
    }

    // ── Whole-document index ──────────────────────────────────────────────────

    /// Index `text` as a document's whole-document entry, as a write at `stamp`.
    ///
    /// Calling again with the same `doc_id` replaces the previous entry.
    ///
    /// Empty text is a removal, not a no-op: a document updated until it has
    /// no indexable words must stop matching the words it used to contain.
    pub(crate) fn index_document_at(
        &mut self,
        collection: &str,
        doc_id: &str,
        text: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        self.index_text(collection, &index_key(collection, ""), doc_id, text, stamp)
    }

    /// Remove a document from the whole-document index, as a write at `stamp`.
    ///
    /// The id is then released when no index of any collection holds it.
    fn remove_document_at(
        &mut self,
        collection: &str,
        doc_id: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        let ended = self.retract(collection, &index_key(collection, ""), doc_id, stamp)?;
        self.release_unless_ended(doc_id, ended, stamp)
    }

    // ── Per-field index ───────────────────────────────────────────────────────

    /// Index a single field value for a document, as a write at `stamp`.
    ///
    /// Calling again with the same collection, field, and `doc_id`
    /// replaces the previous entry (upsert semantics).
    ///
    /// Empty text is a removal, not a no-op: clearing a field must stop the
    /// document matching the words that field used to contain.
    pub(crate) fn index_field_at(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        text: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        self.index_text(
            collection,
            &index_key(collection, field),
            doc_id,
            text,
            stamp,
        )
    }

    /// End the text of every document in every index of `collection` at
    /// `stamp`, as a truncate does. The indexes stay. A versioned end leaves
    /// history that holds each id until the purge drops it. After an
    /// unversioned end, each id no index of any collection holds is released.
    pub(crate) fn end_collection_text(
        &mut self,
        collection: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        let mut ended = HashSet::new();
        for key in self.collection_keys(collection) {
            let Some(idx) = self.indices.get_mut(&key) else {
                continue;
            };
            let held: HashSet<u32> = idx
                .memtable()
                .with_scope_postings(0, 0, key.scope(), |postings| {
                    postings
                        .values()
                        .flat_map(|list| list.iter().map(|posting| posting.doc_id.0))
                        .collect()
                })
                .unwrap_or_default();
            // One pass over the scope prices and reads every held document, so
            // the end costs linear time in the postings, not one scan per document.
            let mut bytes = if stamp.is_versioned() && self.retained.contains_key(&key) {
                super::retained::history_bytes_by_surrogate(&key, idx)
            } else {
                HashMap::new()
            };
            let mut tokens = if stamp.is_versioned() {
                super::versioned::indexed_tokens_by_surrogate(idx, &key)
            } else {
                HashMap::new()
            };
            let mut removed = Vec::with_capacity(held.len());
            for surrogate in held {
                ended.insert(surrogate);
                if let Some(lease) = self.retained.get_mut(&key) {
                    lease.reserve_ended_bytes(
                        Arc::clone(&self.governor),
                        &key,
                        Surrogate(surrogate),
                        bytes.remove(&surrogate).unwrap_or(0),
                        stamp,
                    )?;
                }
                if super::versioned::end_held_version(
                    collection,
                    idx,
                    &key,
                    Surrogate(surrogate),
                    stamp.ordinal,
                    tokens.remove(&surrogate).unwrap_or_default(),
                )? {
                    removed.push(Surrogate(surrogate));
                }
            }
            // The memtable drops the postings of every held document in one
            // pass, and the segment delete sets are read and stored once.
            idx.remove_documents(0, 0, key.scope(), &removed)
                .map_err(|e| fts_err(collection, e))?;
        }
        // A versioned end leaves history that holds each id until the purge.
        if stamp.is_versioned() {
            return Ok(());
        }
        self.release_unheld(ended)
    }

    /// Release the mapping of `doc_id` unless a versioned write at `stamp`
    /// `ended` its held text: that history holds the id until the purge.
    fn release_unless_ended(
        &mut self,
        doc_id: &str,
        ended: bool,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if ended && stamp.is_versioned() {
            return Ok(());
        }
        self.release_id(doc_id)
    }

    /// Release the mapping of `doc_id` when no index of any collection holds it.
    fn release_id(&mut self, doc_id: &str) -> Result<(), LiteError> {
        match self.lookup_surrogate(doc_id) {
            Some(surrogate) => self.release_unheld(HashSet::from([surrogate.0])),
            None => Ok(()),
        }
    }

    // ── Shared primitives ─────────────────────────────────────────────────────

    /// Replace `doc_id`'s entry in the index under `key` with `text`,
    /// creating the index on first use. Empty text removes the entry. The
    /// write runs at `stamp`.
    fn index_text(
        &mut self,
        collection: &str,
        key: &FtsIndexKey,
        doc_id: &str,
        text: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if text.is_empty() {
            return self.retract(collection, key, doc_id, stamp).map(|_| ());
        }
        let surrogate = self.surrogate_for(collection, doc_id)?;
        if !self.indices.contains_key(key) {
            let mut retained = super::retained::RetainedIndex::default();
            retained.reserve_base(Arc::clone(&self.governor), key)?;
            let fresh = self.new_index_for(key)?;
            self.indices.insert(key.to_owned(), fresh);
            self.retained.insert(key.to_owned(), retained);
        }
        let tokens = self
            .indices
            .get(key)
            .ok_or_else(|| {
                fts_err(
                    collection,
                    format!("index '{key}' vanished before analysis"),
                )
            })?
            .analyze_for_collection(0, 0, key.collection(), text)
            .map_err(|error| fts_err(collection, error))?;
        self.retained
            .get_mut(key)
            .ok_or_else(|| fts_err(collection, format!("index lease '{key}' is absent")))?
            .reserve_write(Arc::clone(&self.governor), key, surrogate, &tokens)?;
        self.retract(collection, key, doc_id, stamp)?;
        let idx = self
            .indices
            .get_mut(key)
            .ok_or_else(|| fts_err(collection, format!("index '{key}' vanished mid-write")))?;
        super::versioned::index_at(collection, idx, key, surrogate, &tokens, stamp.ordinal)
    }

    /// Remove `doc_id` from the index under `key`, if the index holds it,
    /// ending its text at `stamp`. The ended text's history memory is
    /// reserved first. Returns whether the index held the document.
    ///
    /// An index holds a document exactly when it records the document's
    /// length, so absent documents skip the posting scan a removal costs.
    fn retract(
        &mut self,
        collection: &str,
        key: &FtsIndexKey,
        doc_id: &str,
        stamp: TextStamp,
    ) -> Result<bool, LiteError> {
        let Some(surrogate) = self.lookup_surrogate(doc_id) else {
            return Ok(false);
        };
        let Some(idx) = self.indices.get_mut(key) else {
            return Ok(false);
        };
        let held = idx
            .backend()
            .read_doc_length(0, 0, key.scope(), surrogate)
            .map_err(|error| fts_err(collection, error))?
            .is_some();
        if !held {
            return Ok(false);
        }
        if let Some(lease) = self.retained.get_mut(key) {
            lease.reserve_ended(Arc::clone(&self.governor), key, idx, surrogate, stamp)?;
        }
        super::versioned::retract_at(collection, idx, key, surrogate, stamp.ordinal)?;
        Ok(true)
    }

    // ── Origin-surrogate reverse map (for FtsIndexDoc / FtsDeleteDoc sync) ────

    /// Register an association between an Origin global surrogate and the
    /// Lite string `doc_id`. Called from the `FtsIndexDoc` execution arm so
    /// `FtsDeleteDoc` can later resolve the Origin surrogate to a string doc_id
    /// and call the proper single-doc removal instead of dropping the collection.
    pub fn register_origin_surrogate(&mut self, origin_surrogate: Surrogate, doc_id: &str) {
        self.origin_surrogate_to_doc_id
            .insert(origin_surrogate.0, doc_id.to_owned());
    }

    /// Remove a single document identified by its Origin-assigned surrogate.
    ///
    /// Returns the removed doc_id, or `None` if the surrogate has no known
    /// Lite mapping (e.g. it was never indexed via this Lite instance).
    pub(crate) fn remove_by_origin_surrogate(
        &mut self,
        collection: &str,
        origin_surrogate: Surrogate,
        stamp: TextStamp,
    ) -> Result<Option<String>, LiteError> {
        let Some(doc_id) = self.origin_surrogate_to_doc_id.remove(&origin_surrogate.0) else {
            tracing::debug!(
                collection,
                sur = origin_surrogate.0,
                "FtsDeleteDoc: no Lite mapping for Origin surrogate — document was never indexed here"
            );
            return Ok(None);
        };
        self.remove_document_at(collection, &doc_id, stamp)?;
        Ok(Some(doc_id))
    }
}

/// Unversioned writes for unit tests that index text with no history.
#[cfg(test)]
impl FtsCollectionManager {
    pub(crate) fn index_document_fields(
        &mut self,
        collection: &str,
        doc_id: &str,
        fields: &HashMap<String, Value>,
    ) -> Result<Vec<(String, String)>, LiteError> {
        self.index_document_fields_at(collection, doc_id, fields, TextStamp::UNVERSIONED)
    }

    pub(crate) fn remove_document_fields(
        &mut self,
        collection: &str,
        doc_id: &str,
    ) -> Result<(), LiteError> {
        self.remove_document_fields_at(collection, doc_id, TextStamp::UNVERSIONED)
    }

    pub(crate) fn index_document(
        &mut self,
        collection: &str,
        doc_id: &str,
        text: &str,
    ) -> Result<(), LiteError> {
        self.index_document_at(collection, doc_id, text, TextStamp::UNVERSIONED)
    }

    pub(crate) fn remove_document(
        &mut self,
        collection: &str,
        doc_id: &str,
    ) -> Result<(), LiteError> {
        self.remove_document_at(collection, doc_id, TextStamp::UNVERSIONED)
    }

    pub(crate) fn index_field(
        &mut self,
        collection: &str,
        field: &str,
        doc_id: &str,
        text: &str,
    ) -> Result<(), LiteError> {
        self.index_field_at(collection, field, doc_id, text, TextStamp::UNVERSIONED)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use nodedb_types::Surrogate;
    use nodedb_types::text_search::TextSearchParams;
    use nodedb_types::value::Value;

    use super::super::registry::test_governor;
    use super::{FtsCollectionManager, TextStamp};
    use crate::engine::fts::manager::index_key;

    fn doc(pairs: &[(&str, &str)]) -> HashMap<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), Value::String((*v).to_owned())))
            .collect()
    }

    fn hits(mgr: &FtsCollectionManager, field: &str, query: &str) -> Vec<String> {
        mgr.search("col", field, query, 10, &TextSearchParams::default())
            .expect("search must succeed")
            .into_iter()
            .map(|r| r.doc_id)
            .collect()
    }

    #[test]
    fn clearing_a_document_removes_it_from_the_index() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document("col", "doc1", "the quick brown fox")
            .expect("index update must succeed");
        assert_eq!(hits(&mgr, "", "quick"), vec!["doc1"]);

        // An update that strips every indexable word is a removal, not a no-op:
        // the document must stop matching the words it used to contain.
        mgr.index_document("col", "doc1", "")
            .expect("index update must succeed");
        assert!(
            hits(&mgr, "", "quick").is_empty(),
            "cleared document must not keep matching its prior terms"
        );
    }

    #[test]
    fn clearing_a_field_removes_it_from_the_field_index() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_field("col", "title", "doc1", "the quick brown fox")
            .expect("index update must succeed");
        assert!(
            !mgr.indices
                .get(&index_key("col", "title"))
                .expect("field index exists")
                .memtable()
                .is_empty(),
            "field index must hold the document's postings"
        );

        mgr.index_field("col", "title", "doc1", "")
            .expect("index update must succeed");
        assert!(
            mgr.indices
                .get(&index_key("col", "title"))
                .expect("field index exists")
                .memtable()
                .is_empty(),
            "cleared field must not keep its prior postings"
        );
    }

    #[test]
    fn schemaless_document_is_indexed_per_field_and_whole() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document_fields("col", "d1", &doc(&[("title", "rust"), ("body", "python")]))
            .expect("index update must succeed");

        assert_eq!(hits(&mgr, "title", "rust"), vec!["d1"]);
        assert!(hits(&mgr, "title", "python").is_empty());
        assert_eq!(hits(&mgr, "body", "python"), vec!["d1"]);
        assert_eq!(hits(&mgr, "", "python"), vec!["d1"]);
    }

    #[test]
    fn rewriting_without_a_field_retracts_it_from_that_field_index() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document_fields("col", "d1", &doc(&[("title", "rust"), ("body", "python")]))
            .expect("index update must succeed");
        mgr.index_document_fields("col", "d1", &doc(&[("title", "rust")]))
            .expect("index update must succeed");

        assert!(hits(&mgr, "body", "python").is_empty());
        assert!(hits(&mgr, "", "python").is_empty());
        assert_eq!(hits(&mgr, "title", "rust"), vec!["d1"]);
    }

    #[test]
    fn removing_a_document_clears_every_index_of_the_collection() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document_fields("col", "d1", &doc(&[("title", "rust"), ("body", "python")]))
            .expect("index update must succeed");
        mgr.remove_document_fields("col", "d1")
            .expect("removal must succeed");

        assert!(hits(&mgr, "title", "rust").is_empty());
        assert!(hits(&mgr, "body", "python").is_empty());
        assert!(hits(&mgr, "", "rust").is_empty());
    }

    #[test]
    fn a_field_named_doc_is_its_own_index() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document_fields("col", "d1", &doc(&[("_doc", "alpha"), ("title", "beta")]))
            .expect("index update must succeed");

        assert_eq!(hits(&mgr, "_doc", "alpha"), vec!["d1"]);
        assert!(
            hits(&mgr, "_doc", "beta").is_empty(),
            "`_doc` holds only its own field"
        );
        assert_eq!(
            hits(&mgr, "", "beta"),
            vec!["d1"],
            "the whole document holds both"
        );
    }

    #[test]
    fn fts_delete_doc_removes_only_targeted_doc() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document("col", "doc1", "rust programming language")
            .expect("index update must succeed");
        mgr.index_document("col", "doc2", "rust is fast and safe")
            .expect("index update must succeed");
        mgr.index_document("col", "doc3", "python is also great")
            .expect("index update must succeed");

        // Register origin surrogate for doc2 (as if FtsIndexDoc was dispatched).
        mgr.register_origin_surrogate(Surrogate(42), "doc2");

        let removed = mgr
            .remove_by_origin_surrogate("col", Surrogate(42), TextStamp::UNVERSIONED)
            .expect("removal must succeed");
        assert!(removed.is_some(), "doc2 must be found and removed");

        let ids = hits(&mgr, "", "rust");
        assert!(
            ids.contains(&"doc1".to_owned()),
            "doc1 must still be present"
        );
        assert!(!ids.contains(&"doc2".to_owned()), "doc2 must be removed");
    }

    #[test]
    fn fts_delete_doc_unknown_surrogate_returns_none() {
        let mut mgr = FtsCollectionManager::new(test_governor());
        mgr.index_document("col", "doc1", "hello world")
            .expect("index update must succeed");

        let removed = mgr
            .remove_by_origin_surrogate("col", Surrogate(99), TextStamp::UNVERSIONED)
            .expect("removal must succeed");
        assert!(removed.is_none(), "unknown surrogate must return None");
        assert_eq!(hits(&mgr, "", "hello"), vec!["doc1"]);
    }

    fn fts_allocated(governor: &nodedb_mem::MemoryGovernor) -> usize {
        governor
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == nodedb_mem::EngineId::Fts)
            .expect("fts engine is tracked")
            .allocated
    }

    fn populated(stamp: TextStamp) -> (FtsCollectionManager, Arc<nodedb_mem::MemoryGovernor>) {
        let governor = test_governor();
        let mut mgr = FtsCollectionManager::new(Arc::clone(&governor));
        for n in 0..200 {
            let fields = doc(&[
                ("title", &format!("alpha item{n}")),
                ("body", &format!("beta gamma word{} word{n}", n % 7)),
            ]);
            mgr.index_document_fields_at("col", &format!("d{n}"), &fields, stamp)
                .expect("index must succeed");
        }
        (mgr, governor)
    }

    #[test]
    fn ending_a_collection_matches_removing_each_document() {
        for (write, end) in [
            (TextStamp::kept(1), TextStamp::kept(2)),
            (TextStamp::transient(1), TextStamp::transient(2)),
            (TextStamp::UNVERSIONED, TextStamp::UNVERSIONED),
        ] {
            let (mut bulk, bulk_gov) = populated(write);
            let (mut each, each_gov) = populated(write);
            bulk.end_collection_text("col", end)
                .expect("end must succeed");
            for n in 0..200 {
                each.remove_document_fields_at("col", &format!("d{n}"), end)
                    .expect("removal must succeed");
            }
            assert_eq!(fts_allocated(&bulk_gov), fts_allocated(&each_gov));
            for (field, query) in [("", "alpha"), ("title", "item5"), ("body", "word3")] {
                assert!(hits(&bulk, field, query).is_empty());
                assert_eq!(hits(&bulk, field, query), hits(&each, field, query));
            }
        }
    }

    #[test]
    fn history_maps_match_the_per_document_scans() {
        let (mgr, _governor) = populated(TextStamp::kept(1));
        let key = index_key("col", "body");
        let idx = mgr.indices.get(&key).expect("body index exists");
        let bytes = super::super::retained::history_bytes_by_surrogate(&key, idx);
        let tokens = super::super::versioned::indexed_tokens_by_surrogate(idx, &key);
        assert_eq!(bytes.len(), 200);
        assert_eq!(tokens.len(), 200);
        for (surrogate, held) in &bytes {
            assert_eq!(
                tokens[surrogate],
                super::super::versioned::indexed_tokens(idx, &key, Surrogate(*surrogate))
            );
            assert_eq!(
                *held,
                super::super::retained::history_bytes_in(&key, idx, Surrogate(*surrogate))
            );
        }
    }
}
