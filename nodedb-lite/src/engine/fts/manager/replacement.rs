// SPDX-License-Identifier: Apache-2.0

//! Private collection candidates reserve IDs from the live manager.

use crate::engine::fts::FtsIndexKey;
use nodedb_fts::UNVERSIONED;
use nodedb_mem::MemoryGovernor;
use nodedb_types::{Surrogate, Value};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use super::registry::{
    FtsCollectionManager, fts_err, index_key, key_of_collection, resident_index,
};
use crate::engine::fts::{LiteFtsIndex, catalog::SearchDeclarationRecord};
use crate::error::LiteError;

pub(crate) struct CollectionReplacement {
    pub(super) collection: String,
    pub(super) record: SearchDeclarationRecord,
    pub(super) indices: HashMap<FtsIndexKey, LiteFtsIndex>,
    pub(super) governor: Arc<MemoryGovernor>,
    pub(super) retained: HashMap<FtsIndexKey, super::retained::RetainedIndex>,
    pub(super) defaults: (String, bool),
}

impl FtsCollectionManager {
    pub(crate) fn begin_replacement(
        &self,
        collection: &str,
        record: SearchDeclarationRecord,
    ) -> Result<CollectionReplacement, LiteError> {
        if record.revision != 0 || record.declaration.is_some() {
            record.check(collection)?;
        }
        let mut replacement = CollectionReplacement {
            collection: collection.into(),
            defaults: record.declaration.as_ref().map_or_else(
                || ("standard".to_owned(), false),
                |declaration| (declaration.analyzer.clone(), declaration.fuzzy),
            ),
            record,
            indices: HashMap::new(),
            governor: Arc::clone(&self.governor),
            retained: HashMap::new(),
        };
        let fields = replacement
            .record
            .declaration
            .as_ref()
            .map(|declaration| declaration.fields.clone());
        if let Some(fields) = fields {
            replacement.ensure_index("")?;
            for field in fields {
                replacement.ensure_index(&field)?;
            }
        }
        Ok(replacement)
    }

    /// The surrogate a rebuild of `collection` indexes `id` under.
    ///
    /// It stays mapped until the replacement of `collection` publishes.
    pub(crate) fn reserve_surrogate(
        &mut self,
        collection: &str,
        id: &str,
    ) -> Result<Surrogate, LiteError> {
        let surrogate = self.surrogate_for(collection, id)?;
        self.reserved
            .entry(collection.to_owned())
            .or_default()
            .insert(surrogate.0);
        Ok(surrogate)
    }

    /// Drop `collection`'s resident postings and leases before an open-time
    /// rebuild replaces them. Nothing serves the collection until the
    /// replacement publishes, so the old leases must not stack on the new ones.
    ///
    /// The ids the dropped indexes held stay mapped. The replacement releases
    /// each one it does not hold again.
    pub(crate) fn release_for_rebuild(&mut self, collection: &str) -> Result<(), LiteError> {
        let system = index_key(collection, "_geohash");
        let dropped =
            self.surrogates_of_indexes(|key| key_of_collection(key, collection) && key != &system)?;
        self.orphaned
            .entry(collection.to_owned())
            .or_default()
            .extend(dropped);
        let dropped_keys: Vec<_> = self
            .indices
            .keys()
            .filter(|key| key_of_collection(key, collection) && *key != &system)
            .cloned()
            .collect();
        self.indices
            .retain(|key, _| !key_of_collection(key, collection) || key == &system);
        self.retained
            .retain(|key, _| !key_of_collection(key, collection) || key == &system);
        for key in dropped_keys {
            self.mark_index_removed(key);
        }
        Ok(())
    }

    /// Swap `replacement` in for the live indexes of its collection.
    ///
    /// Each id the replaced indexes held or the rebuild reserved is then
    /// released when no index holds it.
    pub(crate) fn publish_replacement(
        &mut self,
        replacement: CollectionReplacement,
    ) -> Result<(), LiteError> {
        let CollectionReplacement {
            collection,
            record,
            indices,
            retained,
            ..
        } = replacement;
        let system = index_key(&collection, "_geohash");
        let replaced =
            self.surrogates_of_indexes(|key| key_of_collection(key, &collection) && key != &system);
        let replaced_keys: Vec<_> = self
            .indices
            .keys()
            .filter(|key| key_of_collection(key, &collection) && *key != &system)
            .cloned()
            .collect();
        self.indices
            .retain(|key, _| !key_of_collection(key, &collection) || key == &system);
        self.retained
            .retain(|key, _| !key_of_collection(key, &collection) || key == &system);
        let mut candidates = self.reserved.remove(&collection).unwrap_or_default();
        candidates.extend(self.orphaned.remove(&collection).unwrap_or_default());
        let new_keys: Vec<_> = indices.keys().cloned().collect();
        self.indices.extend(indices);
        self.retained.extend(retained);
        for key in replaced_keys {
            if !self.indices.contains_key(&key) {
                self.mark_index_removed(key);
            }
        }
        for key in new_keys {
            self.mark_index_dirty(key, true);
        }
        self.mark_surrogates_dirty();
        self.needs_complete = true;
        self.stale.remove(&collection);
        self.clear_suspended(&collection);
        self.remove_declaration_policy(&collection);
        if let Some(declaration) = &record.declaration {
            self.collection_analyzers
                .insert(collection.clone(), declaration.analyzer.clone());
            self.collection_fuzzy_defaults
                .insert(collection.clone(), declaration.fuzzy);
        }
        if record.revision != 0 {
            self.declarations.insert(collection, record);
        }
        candidates.extend(replaced?);
        self.release_unheld(candidates)
    }
}

impl CollectionReplacement {
    pub(crate) fn index_document_fields(
        &mut self,
        _id: &str,
        surrogate: Surrogate,
        fields: &HashMap<String, Value>,
    ) -> Result<(), LiteError> {
        self.index_version(surrogate, fields, UNVERSIONED)
    }

    /// Replay a live version of document `surrogate` stored at system-time
    /// ordinal `ordinal`: its text replaces the document's text in every
    /// index, and the replaced text ends at `ordinal`.
    pub(crate) fn index_version(
        &mut self,
        surrogate: Surrogate,
        fields: &HashMap<String, Value>,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        let texts = super::fields::selected_texts(fields, self.record.declaration.as_ref());
        let whole = super::fields::joined_text(&texts);
        self.index_text("", surrogate, &whole, ordinal)?;
        let mut written: HashSet<FtsIndexKey> = HashSet::from([index_key(&self.collection, "")]);
        for (field, text) in texts {
            if !field.is_empty() {
                self.index_text(field, surrogate, text, ordinal)?;
                written.insert(index_key(&self.collection, field));
            }
        }
        self.retract_except(surrogate, &written, ordinal)
    }

    /// Replay a tombstone of document `surrogate` stored at system-time
    /// ordinal `ordinal`: the document's text ends there in every index.
    pub(crate) fn remove_version(
        &mut self,
        surrogate: Surrogate,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        self.retract_except(surrogate, &HashSet::new(), ordinal)
    }

    /// End the text of `surrogate` at `ordinal` in every index outside `kept`.
    fn retract_except(
        &mut self,
        surrogate: Surrogate,
        kept: &HashSet<FtsIndexKey>,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        for (key, index) in self.indices.iter_mut() {
            if !kept.contains(key) {
                if ordinal != UNVERSIONED
                    && let Some(retained) = self.retained.get_mut(key)
                {
                    retained.reserve_history(
                        Arc::clone(&self.governor),
                        key,
                        index,
                        surrogate,
                        ordinal,
                    )?;
                }
                super::versioned::retract_at(&self.collection, index, key, surrogate, ordinal)?;
                if let Some(retained) = self.retained.get_mut(key) {
                    retained.release_live(Arc::clone(&self.governor), key, surrogate);
                }
            }
        }
        Ok(())
    }

    /// Replace the text of `surrogate` in the `field` index with `text`, at
    /// system-time ordinal `ordinal`. Empty text removes the document.
    pub(super) fn index_text(
        &mut self,
        field: &str,
        surrogate: Surrogate,
        text: &str,
        ordinal: i64,
    ) -> Result<(), LiteError> {
        let key = index_key(&self.collection, field);
        let retract_only = |this: &mut Self| -> Result<(), LiteError> {
            if let Some(index) = this.indices.get_mut(&key) {
                if ordinal != UNVERSIONED
                    && let Some(retained) = this.retained.get_mut(&key)
                {
                    retained.reserve_history(
                        Arc::clone(&this.governor),
                        &key,
                        index,
                        surrogate,
                        ordinal,
                    )?;
                }
                super::versioned::retract_at(&this.collection, index, &key, surrogate, ordinal)?;
                if let Some(retained) = this.retained.get_mut(&key) {
                    retained.release_live(Arc::clone(&this.governor), &key, surrogate);
                }
            }
            Ok(())
        };
        if text.is_empty() {
            return retract_only(self);
        }
        self.ensure_index(field)?;
        let tokens = self
            .indices
            .get(&key)
            .ok_or_else(|| {
                fts_err(
                    &self.collection,
                    format!("candidate index '{key}' is absent"),
                )
            })?
            .analyze_for_collection(0, 0, key.collection(), text)
            .map_err(|error| fts_err(&self.collection, error))?;
        if tokens.is_empty() {
            return retract_only(self);
        }
        let prev_history = if ordinal != UNVERSIONED {
            let index = self.indices.get(&key).ok_or_else(|| {
                fts_err(
                    &self.collection,
                    format!("candidate index '{key}' is absent"),
                )
            })?;
            let bytes = super::retained::history_bytes_in(&key, index, surrogate);
            super::retained::reserve_history_bytes(Arc::clone(&self.governor), &key, bytes)?
        } else {
            None
        };
        let retained = self.retained.get_mut(&key).ok_or_else(|| {
            fts_err(
                &self.collection,
                format!("candidate lease '{key}' is absent"),
            )
        })?;
        retained.reserve_write(Arc::clone(&self.governor), &key, surrogate, &tokens)?;
        retained.record_ended_token(
            surrogate,
            super::stamp::TextStamp::kept(ordinal),
            prev_history,
        );
        let index = self.indices.get_mut(&key).ok_or_else(|| {
            fts_err(
                &self.collection,
                format!("candidate index '{key}' is absent"),
            )
        })?;
        super::versioned::retract_at(&self.collection, index, &key, surrogate, ordinal)?;
        super::versioned::index_at(&self.collection, index, &key, surrogate, &tokens, ordinal)
    }

    fn ensure_index(&mut self, field: &str) -> Result<(), LiteError> {
        let key = index_key(&self.collection, field);
        if !self.indices.contains_key(&key) {
            let mut retained = super::retained::RetainedIndex::default();
            retained.reserve_base(Arc::clone(&self.governor), &key)?;
            let index = resident_index(Arc::clone(&self.governor));
            let (analyzer, fuzzy) = (&self.defaults.0, self.defaults.1);
            index
                .set_collection_analyzer(0, 0, key.collection(), analyzer)
                .map_err(|error| fts_err(&self.collection, error))?;
            index
                .set_collection_fuzzy(0, 0, key.collection(), fuzzy)
                .map_err(|error| fts_err(&self.collection, error))?;
            self.indices.insert(key.clone(), index);
            self.retained.insert(key, retained);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::fts::manager::test_governor;
    use nodedb_types::text_search::TextSearchParams;

    #[test]
    fn unpublished_candidates_leave_prior_postings_and_surrogate_reservations_intact() {
        let mut manager = FtsCollectionManager::new(test_governor());
        manager.index_document("docs", "old", "alpha").unwrap();
        manager.index_document("other", "other", "gamma").unwrap();
        let record = manager.next_declaration_record("docs", &None).unwrap();
        let mut candidate = manager.begin_replacement("docs", record).unwrap();
        let reserved = manager.reserve_surrogate("docs", "new").unwrap();
        candidate
            .index_document_fields(
                "new",
                reserved,
                &HashMap::from([("title".into(), Value::String("beta".into()))]),
            )
            .unwrap();
        assert_eq!(manager.reserve_surrogate("docs", "new").unwrap(), reserved);
        assert_eq!(
            manager
                .search("docs", "", "alpha", 10, &TextSearchParams::default())
                .unwrap()
                .len(),
            1
        );
        manager.publish_replacement(candidate).unwrap();
        assert!(
            manager
                .search("docs", "", "alpha", 10, &TextSearchParams::default())
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            manager
                .search("docs", "", "beta", 10, &TextSearchParams::default())
                .unwrap()
                .len(),
            1
        );
        assert_eq!(
            manager
                .search("other", "", "gamma", 10, &TextSearchParams::default())
                .unwrap()
                .len(),
            1
        );
    }
    fn allocated(governor: &MemoryGovernor) -> usize {
        governor
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == nodedb_mem::EngineId::Fts)
            .unwrap()
            .allocated
    }

    #[test]
    fn candidate_leases_release_on_drop_and_move_into_resident_indices() {
        let governor = test_governor();
        let mut manager = FtsCollectionManager::new(Arc::clone(&governor));
        manager.index_document("docs", "id", "alpha").unwrap();
        let prior = allocated(&governor);
        let fields = HashMap::from([("title".into(), Value::String("beta".into()))]);
        let mut candidate = manager
            .begin_replacement("docs", manager.current_declaration_record("docs"))
            .unwrap();
        let surrogate = manager.reserve_surrogate("docs", "id").unwrap();
        candidate
            .index_document_fields("id", surrogate, &fields)
            .unwrap();
        assert!(allocated(&governor) > prior);
        drop(candidate);
        assert_eq!(allocated(&governor), prior);
        let mut candidate = manager
            .begin_replacement("docs", manager.current_declaration_record("docs"))
            .unwrap();
        candidate
            .index_document_fields("id", surrogate, &fields)
            .unwrap();
        manager.publish_replacement(candidate).unwrap();
        let resident = allocated(&governor);
        for _ in 0..100 {
            manager
                .index_document_fields("docs", "id", &fields)
                .unwrap();
        }
        assert_eq!(allocated(&governor), resident);
        manager.drop_collection("docs").unwrap();
        assert_eq!(allocated(&governor), 0);
    }

    #[test]
    fn candidate_and_live_whole_document_phrases_share_field_order() {
        let mut manager = FtsCollectionManager::new(test_governor());
        let fields = HashMap::from([
            ("z".into(), Value::String("beta".into())),
            ("a".into(), Value::String("alpha".into())),
        ]);
        let phrase = vec!["alpha".into(), "beta".into()];
        let params = TextSearchParams::default();
        manager
            .index_document_fields("docs", "id", &fields)
            .unwrap();
        assert_eq!(
            manager
                .phrase_search("docs", "", &phrase, 10, &params)
                .unwrap()
                .len(),
            1
        );
        for declaration in [
            Some(crate::engine::fts::catalog::SearchDeclaration {
                name: "fts_docs".into(),
                fields: vec!["z".into(), "a".into()],
                analyzer: "standard".into(),
                fuzzy: false,
            }),
            None,
        ] {
            let record = manager
                .next_declaration_record("docs", &declaration)
                .unwrap();
            let mut candidate = manager.begin_replacement("docs", record).unwrap();
            let surrogate = manager.reserve_surrogate("docs", "id").unwrap();
            candidate
                .index_document_fields("id", surrogate, &fields)
                .unwrap();
            manager.publish_replacement(candidate).unwrap();
            assert_eq!(
                manager
                    .phrase_search("docs", "", &phrase, 10, &params)
                    .unwrap()
                    .len(),
                1
            );
            manager
                .index_document_fields("docs", "id", &fields)
                .unwrap();
            assert_eq!(
                manager
                    .phrase_search("docs", "", &phrase, 10, &params)
                    .unwrap()
                    .len(),
                1
            );
        }
    }
}
