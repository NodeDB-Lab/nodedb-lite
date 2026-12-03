// SPDX-License-Identifier: Apache-2.0

//! Stage one statement's text changes against the live indexes without changing them.
//!
//! A stage reads the live indexes and leases, and copies neither. It records each
//! index change as a step and reserves only the memory the steps add. The text a
//! step leaves for a document stays in an overlay, so later rows of the same
//! statement price their history against it.

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;

use nodedb_fts::backend::FtsBackend;
use nodedb_types::{Surrogate, Value};

use super::prepared::{PreparedCollectionMutation, StagedSurrogates, StepChange, TextStep};
use super::registry::{
    FtsCollectionManager, fts_err, index_key, key_of_collection, resident_index,
};
use super::retained::{LeaseGrowth, history_bytes_in, history_bytes_of};
use super::stamp::TextStamp;
use crate::engine::fts::catalog::SearchDeclaration;
use crate::engine::fts::{FtsIndexKey, LiteFtsIndex};
use crate::error::LiteError;

pub(super) struct Stage<'m> {
    manager: &'m FtsCollectionManager,
    collection: String,
    declaration: Option<&'m SearchDeclaration>,
    analyzer: String,
    fuzzy: bool,
    owns_system: bool,
    system: FtsIndexKey,
    /// Statements of the same commit staged earlier and not yet published.
    pending: Vec<Arc<StagedSurrogates>>,
    forward: HashMap<String, u32>,
    next_surrogate: u32,
    created: HashMap<FtsIndexKey, LiteFtsIndex>,
    growth: HashMap<FtsIndexKey, LeaseGrowth>,
    steps: Vec<TextStep>,
    /// History bytes of the text a staged step leaves for `(key, surrogate)`. Zero: none.
    held: HashMap<(FtsIndexKey, u32), usize>,
}

impl<'m> Stage<'m> {
    pub(super) fn new(
        manager: &'m FtsCollectionManager,
        collection: &str,
        owns_system: bool,
        pending: Vec<Arc<StagedSurrogates>>,
    ) -> Self {
        let next_surrogate = pending
            .iter()
            .map(|stage| stage.next_surrogate)
            .fold(manager.next_surrogate, u32::max);
        Self {
            manager,
            collection: collection.to_owned(),
            declaration: manager.declaration_for(collection),
            analyzer: manager
                .collection_analyzers
                .get(collection)
                .cloned()
                .unwrap_or_else(|| "standard".to_owned()),
            fuzzy: manager
                .collection_fuzzy_defaults
                .get(collection)
                .copied()
                .unwrap_or(false),
            owns_system,
            system: index_key(collection, "_geohash"),
            pending,
            forward: HashMap::new(),
            next_surrogate,
            created: HashMap::new(),
            growth: HashMap::new(),
            steps: Vec::new(),
            held: HashMap::new(),
        }
    }

    pub(super) fn declaration(&self) -> Option<&'m SearchDeclaration> {
        self.declaration
    }

    /// The surrogate `id` holds live, in this statement, or in an earlier statement of the commit.
    pub(super) fn lookup(&self, id: &str) -> Option<Surrogate> {
        self.manager
            .lookup_surrogate(id)
            .or_else(|| self.forward.get(id).copied().map(Surrogate))
            .or_else(|| {
                self.pending
                    .iter()
                    .find_map(|stage| stage.forward.get(id).copied().map(Surrogate))
            })
    }

    /// Assign the next surrogate to `id`, which holds none yet.
    pub(super) fn assign(&mut self, id: &str) -> Result<Surrogate, LiteError> {
        let surrogate = self.next_surrogate;
        self.next_surrogate = surrogate.checked_add(1).ok_or_else(|| {
            fts_err(
                &self.collection,
                format!("no surrogate left for document '{id}': all u32 surrogates are assigned"),
            )
        })?;
        self.forward.insert(id.to_owned(), surrogate);
        Ok(Surrogate(surrogate))
    }

    pub(super) fn finish(self) -> PreparedCollectionMutation {
        PreparedCollectionMutation {
            surrogates: Arc::new(StagedSurrogates {
                collection: self.collection.clone(),
                forward: self.forward,
                next_surrogate: self.next_surrogate,
                referenced: self.steps.iter().map(|step| step.surrogate.0).collect(),
            }),
            collection: self.collection,
            created: self.created,
            growth: self.growth,
            steps: VecDeque::from(self.steps),
            purges: Vec::new(),
            emptied: HashSet::new(),
            installed: false,
        }
    }

    /// Stage a live version of `surrogate` at `stamp`: its text replaces the
    /// document's text in every index, and the replaced text ends at the stamp.
    pub(super) fn index_version(
        &mut self,
        surrogate: Surrogate,
        fields: &HashMap<String, Value>,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        let texts = super::fields::selected_texts(fields, self.declaration);
        let whole = super::fields::joined_text(&texts);
        self.index_text("", surrogate, &whole, stamp)?;
        let mut written: HashSet<FtsIndexKey> = HashSet::from([index_key(&self.collection, "")]);
        for (field, text) in texts {
            if !field.is_empty() {
                self.index_text(field, surrogate, text, stamp)?;
                written.insert(index_key(&self.collection, field));
            }
        }
        self.retract_except(surrogate, &written, stamp)
    }

    /// Stage a tombstone of `surrogate` at `stamp`: its text ends there in every index.
    pub(super) fn remove_version(
        &mut self,
        surrogate: Surrogate,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        self.retract_except(surrogate, &HashSet::new(), stamp)
    }

    /// Stage `text` as the text of `surrogate` in the `field` index at `stamp`.
    /// Empty text ends the document's text there.
    pub(super) fn index_text(
        &mut self,
        field: &str,
        surrogate: Surrogate,
        text: &str,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        let key = index_key(&self.collection, field);
        if text.is_empty() {
            return self.retract(key, surrogate, stamp);
        }
        self.ensure_index(&key)?;
        let tokens = self
            .index(&key)
            .ok_or_else(|| fts_err(&self.collection, format!("staged index '{key}' is absent")))?
            .analyze_for_collection(0, 0, key.collection(), text)
            .map_err(|error| fts_err(&self.collection, error))?;
        if tokens.is_empty() {
            return self.retract(key, surrogate, stamp);
        }
        let history = self.held_history(&key, surrogate)?;
        let manager = self.manager;
        let governor = Arc::clone(&manager.governor);
        let growth = self
            .growth
            .entry(key.clone())
            .or_insert_with(|| LeaseGrowth::over(manager.retained.get(&key)));
        growth.reserve_write(
            manager.retained.get(&key),
            Arc::clone(&governor),
            &key,
            surrogate,
            &tokens,
        )?;
        growth.reserve_ended(governor, &key, surrogate, history, stamp)?;
        self.held
            .insert((key.clone(), surrogate.0), history_bytes_of(&key, &tokens));
        self.steps.push(TextStep {
            key,
            surrogate,
            change: StepChange::Write {
                tokens,
                ordinal: stamp.ordinal,
            },
        });
        Ok(())
    }

    /// End the text of `surrogate` at `stamp` in every index outside `kept`.
    fn retract_except(
        &mut self,
        surrogate: Surrogate,
        kept: &HashSet<FtsIndexKey>,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        for key in self.collection_keys() {
            if !kept.contains(&key) {
                self.retract(key, surrogate, stamp)?;
            }
        }
        Ok(())
    }

    /// Stage the end of `surrogate`'s text in `key` at `stamp`. A document the index
    /// does not hold stages nothing.
    fn retract(
        &mut self,
        key: FtsIndexKey,
        surrogate: Surrogate,
        stamp: TextStamp,
    ) -> Result<(), LiteError> {
        if !self.holds(&key, surrogate)? {
            return Ok(());
        }
        let history = if stamp.is_versioned() {
            self.held_history(&key, surrogate)?
        } else {
            0
        };
        let manager = self.manager;
        let growth = self
            .growth
            .entry(key.clone())
            .or_insert_with(|| LeaseGrowth::over(manager.retained.get(&key)));
        growth.reserve_retract(surrogate);
        if stamp.is_versioned() {
            growth.reserve_ended(
                Arc::clone(&manager.governor),
                &key,
                surrogate,
                history,
                stamp,
            )?;
        }
        self.held.insert((key.clone(), surrogate.0), 0);
        self.steps.push(TextStep {
            key,
            surrogate,
            change: StepChange::Write {
                tokens: Vec::new(),
                ordinal: stamp.ordinal,
            },
        });
        Ok(())
    }

    /// Stage the erasure of `surrogate` from every index of the collection.
    ///
    /// Each step removes the live text and every history row, so it releases live memory.
    pub(super) fn purge(&mut self, surrogate: Surrogate) {
        let manager = self.manager;
        for key in self.collection_keys() {
            self.growth
                .entry(key.clone())
                .or_insert_with(|| LeaseGrowth::over(manager.retained.get(&key)))
                .reserve_retract(surrogate);
            self.held.insert((key.clone(), surrogate.0), 0);
            self.steps.push(TextStep {
                key,
                surrogate,
                change: StepChange::Purge,
            });
        }
    }

    /// Create an empty index for `key` with the collection defaults, unless one exists.
    fn ensure_index(&mut self, key: &FtsIndexKey) -> Result<(), LiteError> {
        if self.index(key).is_some() {
            return Ok(());
        }
        let governor = Arc::clone(&self.manager.governor);
        let mut growth = LeaseGrowth::over(None);
        growth.reserve_base(Arc::clone(&governor), key)?;
        let index = resident_index(governor);
        index
            .set_collection_analyzer(0, 0, key.collection(), &self.analyzer)
            .map_err(|error| fts_err(&self.collection, error))?;
        index
            .set_collection_fuzzy(0, 0, key.collection(), self.fuzzy)
            .map_err(|error| fts_err(&self.collection, error))?;
        self.created.insert(key.clone(), index);
        self.growth.insert(key.clone(), growth);
        Ok(())
    }

    /// The index a step on `key` applies to: a live one, or one this statement creates.
    fn index(&self, key: &FtsIndexKey) -> Option<&LiteFtsIndex> {
        self.manager
            .indices
            .get(key)
            .or_else(|| self.created.get(key))
    }

    /// Every index of the collection a removal reaches, live and created alike.
    fn collection_keys(&self) -> Vec<FtsIndexKey> {
        self.manager
            .indices
            .keys()
            .chain(self.created.keys())
            .filter(|key| {
                key_of_collection(key, &self.collection)
                    && (self.owns_system || **key != self.system)
            })
            .cloned()
            .collect()
    }

    /// Whether `key` holds text of `surrogate` once the steps staged so far apply.
    fn holds(&self, key: &FtsIndexKey, surrogate: Surrogate) -> Result<bool, LiteError> {
        if let Some(history) = self.held.get(&(key.clone(), surrogate.0)) {
            return Ok(*history != 0);
        }
        match self.manager.indices.get(key) {
            Some(index) => Ok(index
                .backend()
                .read_doc_length(0, 0, key.scope(), surrogate)
                .map_err(|error| fts_err(&self.collection, error))?
                .is_some()),
            None => Ok(false),
        }
    }

    /// History bytes the text of `surrogate` in `key` adds when a staged step ends it.
    fn held_history(&self, key: &FtsIndexKey, surrogate: Surrogate) -> Result<usize, LiteError> {
        if let Some(history) = self.held.get(&(key.clone(), surrogate.0)) {
            return Ok(*history);
        }
        Ok(match self.manager.indices.get(key) {
            Some(index) if self.holds(key, surrogate)? => history_bytes_in(key, index, surrogate),
            _ => 0,
        })
    }
}
