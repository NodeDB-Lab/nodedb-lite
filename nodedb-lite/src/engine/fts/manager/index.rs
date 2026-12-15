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
            if let Some(lease) = self.retained.get_mut(&key) {
                lease.clear_live();
            }
            self.mark_index_dirty(key, false);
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
        let is_new = !self.indices.contains_key(key);
        if is_new {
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
        if tokens.is_empty() {
            return self.retract(collection, key, doc_id, stamp).map(|_| ());
        }
        let prev_history = {
            let idx = self.indices.get(key).ok_or_else(|| {
                fts_err(collection, format!("index '{key}' vanished before write"))
            })?;
            let held = idx
                .backend()
                .read_doc_length(0, 0, key.scope(), surrogate)
                .map_err(|error| fts_err(collection, error))?
                .is_some();
            if held && stamp.is_versioned() {
                let bytes = super::retained::history_bytes_in(key, idx, surrogate);
                super::retained::reserve_history_bytes(Arc::clone(&self.governor), key, bytes)?
            } else {
                None
            }
        };
        let lease = self
            .retained
            .get_mut(key)
            .ok_or_else(|| fts_err(collection, format!("index lease '{key}' is absent")))?;
        lease.reserve_write(Arc::clone(&self.governor), key, surrogate, &tokens)?;
        lease.record_ended_token(surrogate, stamp, prev_history);
        let idx = self
            .indices
            .get_mut(key)
            .ok_or_else(|| fts_err(collection, format!("index '{key}' vanished mid-write")))?;
        super::versioned::retract_at(collection, idx, key, surrogate, stamp.ordinal)?;
        super::versioned::index_at(collection, idx, key, surrogate, &tokens, stamp.ordinal)?;
        self.mark_index_dirty(key.clone(), is_new);
        Ok(())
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
        if stamp.is_versioned()
            && let Some(lease) = self.retained.get_mut(key)
        {
            let bytes = super::retained::history_bytes_in(key, idx, surrogate);
            lease.reserve_ended_bytes(Arc::clone(&self.governor), key, surrogate, bytes, stamp)?;
        }
        super::versioned::retract_at(collection, idx, key, surrogate, stamp.ordinal)?;
        if let Some(lease) = self.retained.get_mut(key) {
            lease.release_live(Arc::clone(&self.governor), key, surrogate);
        }
        self.mark_index_dirty(key.clone(), false);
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
#[path = "index_tests.rs"]
mod tests;
