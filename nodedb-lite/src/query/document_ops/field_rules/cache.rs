// SPDX-License-Identifier: Apache-2.0

//! The compiled field rules of every schemaless collection, kept per
//! collection.
//!
//! A write reads its collection's rules with one map lookup. The first
//! write to a collection compiles them from its metadata. A DDL statement
//! or a sync import that changes a collection's metadata forgets its rules,
//! and the next write compiles them again.
//!
//! Each forget advances a generation. A compile records the generation it
//! read the metadata under, and its rules enter the map only when no forget
//! ran since. A compile racing a DDL statement never caches the metadata
//! the statement replaced.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_types::Namespace;

use crate::error::LiteError;
use crate::nodedb::CollectionMeta;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::rules::SchemalessFieldRules;

#[derive(Default)]
struct CacheState {
    /// Advances on every forget.
    generation: u64,
    rules: HashMap<String, Arc<SchemalessFieldRules>>,
}

/// The field rules of every collection a write reached.
pub(crate) struct FieldRulesCache {
    state: Mutex<CacheState>,
    /// The rules every collection with no declared column shares.
    empty: Arc<SchemalessFieldRules>,
}

impl Default for FieldRulesCache {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            empty: Arc::new(SchemalessFieldRules::empty()),
        }
    }
}

impl FieldRulesCache {
    /// The cached rules of `collection`.
    fn get(&self, collection: &str) -> Result<Option<Arc<SchemalessFieldRules>>, LiteError> {
        let state = self.state.lock().map_err(|_| LiteError::LockPoisoned)?;
        Ok(state.rules.get(collection).cloned())
    }

    /// The generation a compile starts under.
    fn generation(&self) -> Result<u64, LiteError> {
        Ok(self
            .state
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .generation)
    }

    /// Cache `rules` for `collection` when no forget ran since `generation`.
    /// Returns the rules a write uses: the shared empty set when `rules`
    /// change no write.
    fn store(
        &self,
        collection: &str,
        generation: u64,
        rules: SchemalessFieldRules,
    ) -> Result<Arc<SchemalessFieldRules>, LiteError> {
        let rules = if rules.is_empty() && !rules.crdt() && !rules.schemaless_inferable() {
            Arc::clone(&self.empty)
        } else {
            Arc::new(rules)
        };
        let mut state = self.state.lock().map_err(|_| LiteError::LockPoisoned)?;
        if state.generation == generation {
            state
                .rules
                .insert(collection.to_owned(), Arc::clone(&rules));
        }
        Ok(rules)
    }

    /// Forget the rules of `collection`. Its next write compiles them from
    /// its metadata.
    pub(crate) fn forget(&self, collection: &str) -> Result<(), LiteError> {
        let mut state = self.state.lock().map_err(|_| LiteError::LockPoisoned)?;
        state.generation = state.generation.wrapping_add(1);
        state.rules.remove(collection);
        Ok(())
    }
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// The field rules of `collection`, compiled from its stored metadata on
    /// the first write.
    pub(crate) async fn field_rules(
        &self,
        collection: &str,
    ) -> Result<Arc<SchemalessFieldRules>, LiteError> {
        if let Some(rules) = self.field_rule_cache.get(collection)? {
            return Ok(rules);
        }
        let generation = self.field_rule_cache.generation()?;
        let meta = read_meta(&*self.storage, collection).await?;
        let compiled = self.compile_rules(collection, meta.as_ref())?;
        self.field_rule_cache
            .store(collection, generation, compiled)
    }

    /// [`Self::field_rules`] for a caller that read `meta` itself, after
    /// `generation` from [`Self::field_rules_generation`].
    pub(crate) fn field_rules_of(
        &self,
        collection: &str,
        generation: u64,
        meta: Option<&CollectionMeta>,
    ) -> Result<Arc<SchemalessFieldRules>, LiteError> {
        if let Some(rules) = self.field_rule_cache.get(collection)? {
            return Ok(rules);
        }
        let compiled = self.compile_rules(collection, meta)?;
        self.field_rule_cache
            .store(collection, generation, compiled)
    }

    fn compile_rules(
        &self,
        collection: &str,
        meta: Option<&CollectionMeta>,
    ) -> Result<SchemalessFieldRules, LiteError> {
        match meta {
            Some(meta) => SchemalessFieldRules::compile(Some(meta)),
            None if !crate::nodedb::collection::is_reserved_collection(collection)
                && self.strict.schema(collection).is_none()
                && {
                    #[cfg(feature = "columnar")]
                    {
                        self.columnar.schema(collection)?.is_none()
                    }
                    #[cfg(not(feature = "columnar"))]
                    {
                        true
                    }
                } =>
            {
                Ok(SchemalessFieldRules::implicit(collection))
            }
            None => Ok(SchemalessFieldRules::empty()),
        }
    }

    /// The generation a caller reads collection metadata under, before it
    /// hands that metadata to [`Self::field_rules_of`].
    pub(crate) fn field_rules_generation(&self) -> Result<u64, LiteError> {
        self.field_rule_cache.generation()
    }

    /// Forget the field rules of `collection`, whose metadata changed.
    pub(crate) fn forget_field_rules(&self, collection: &str) -> Result<(), LiteError> {
        self.field_rule_cache.forget(collection)
    }
}

/// The stored metadata of `collection`, `None` when it has none.
pub(in crate::query::document_ops) async fn read_meta<S: StorageEngine>(
    storage: &S,
    collection: &str,
) -> Result<Option<CollectionMeta>, LiteError> {
    storage
        .get(
            Namespace::Meta,
            format!("collection:{collection}").as_bytes(),
        )
        .await?
        .as_deref()
        .map(|bytes| {
            sonic_rs::from_slice::<CollectionMeta>(bytes).map_err(|error| LiteError::Corrupted {
                detail: format!("collection metadata for '{collection}' is invalid: {error}"),
            })
        })
        .transpose()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn declared(fields: &[(&str, &str)]) -> SchemalessFieldRules {
        let meta = CollectionMeta {
            name: "c".into(),
            collection_type: "document".into(),
            created_at_ms: 0,
            fields: fields
                .iter()
                .map(|(name, type_text)| (name.to_string(), type_text.to_string()))
                .collect(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        SchemalessFieldRules::compile(Some(&meta)).expect("compile")
    }

    fn non_schemaless(kind: &str) -> SchemalessFieldRules {
        let meta = CollectionMeta {
            name: "c".into(),
            collection_type: kind.into(),
            created_at_ms: 0,
            fields: vec![("k".into(), "TEXT PRIMARY KEY".into())],
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        SchemalessFieldRules::compile(Some(&meta)).expect("compile")
    }

    /// A stored rule set serves every later lookup until it is forgotten.
    #[test]
    fn forget_drops_the_cached_rules() {
        let cache = FieldRulesCache::default();
        let generation = cache.generation().expect("generation");
        let stored = cache
            .store("c", generation, declared(&[("n", "INT")]))
            .expect("store");
        let cached = cache.get("c").expect("get").expect("cached");
        assert!(Arc::ptr_eq(&stored, &cached));

        cache.forget("c").expect("forget");
        assert!(cache.get("c").expect("get").is_none());
    }

    /// A compile that started before a forget is not cached.
    #[test]
    fn a_compile_racing_a_forget_is_not_cached() {
        let cache = FieldRulesCache::default();
        let generation = cache.generation().expect("generation");
        cache.forget("c").expect("forget");
        let rules = cache
            .store("c", generation, declared(&[("n", "INT")]))
            .expect("store");
        assert!(!rules.is_empty());
        assert!(cache.get("c").expect("get").is_none());
    }

    /// Non-schemaless collections with no field rules share one empty rule set,
    /// while inferable schemaless collections keep distinct `known_fields`.
    #[test]
    fn non_schemaless_collections_share_the_empty_rules() {
        let cache = FieldRulesCache::default();
        let generation = cache.generation().expect("generation");
        let k1 = cache
            .store("k1", generation, non_schemaless("kv"))
            .expect("store");
        let k2 = cache
            .store("k2", generation, non_schemaless("kv"))
            .expect("store");
        assert!(Arc::ptr_eq(&k1, &k2));
        assert!(Arc::ptr_eq(&k1, &cache.empty));

        let a = cache.store("a", generation, declared(&[])).expect("store");
        let b = cache
            .store("b", generation, declared(&[("t", "TEXT")]))
            .expect("store");
        assert!(a.schemaless_inferable());
        assert!(b.schemaless_inferable());
        assert!(!Arc::ptr_eq(&a, &b));
        assert!(b.known_fields().contains("t"));
        assert!(!a.known_fields().contains("t"));
    }
}
