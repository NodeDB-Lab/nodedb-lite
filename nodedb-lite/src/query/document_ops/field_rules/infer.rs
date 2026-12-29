// SPDX-License-Identifier: Apache-2.0

//! Infer `'any'` fields from local schemaless document writes.
//!
//! When a schemaless write introduces fields absent from its collection's
//! metadata, this module collects those field names, prepares one durable
//! `CollectionMeta` update (`descriptor_version + 1`, or `2` when creating
//! metadata for an implicit schemaless collection) to commit in the same batch,
//! and refreshes in-memory field rules and schema versions on publication.

use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex};

use nodedb_types::Namespace;
use nodedb_types::columnar::UNTYPED_DECLARED_TYPE;
use nodedb_types::columnar::schema::{TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL};

use crate::error::LiteError;
use crate::nodedb::collection::is_reserved_collection;
use crate::nodedb::{CollectionMeta, LockExt};
use crate::query::catalog_columns::DOCUMENT_KEY;
use crate::query::document_ops::source_commit::{OwnedSourceCommit, SourceCommitFinalizer};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::CommitId;
use crate::storage::publish_notes::PublishNotes;
use crate::storage::source_commit::PreparedSourcePublication;

use super::apply::PreparedFields;
use super::cache::FieldRulesCache;
use super::rules::SchemalessFieldRules;

/// Return sorted unique field names from `prepared` that are absent from `rules`.
///
/// Skips `"id"`, the declared primary key, bitemporal metadata columns, and
/// `rules.known_fields`. Returns immediately when `!rules.schemaless_inferable`.
pub(crate) fn new_inferred_names(
    rules: &SchemalessFieldRules,
    prepared: &PreparedFields<'_>,
) -> Vec<String> {
    if !rules.schemaless_inferable() {
        return Vec::new();
    }
    let mut names: Vec<String> = prepared
        .fields()
        .keys()
        .filter(|name| {
            is_inferable_field(name, rules.primary_key(), |field| {
                rules.known_fields().contains(field)
            })
        })
        .cloned()
        .collect();
    names.sort_unstable();
    names
}

fn is_inferable_field(name: &str, primary_key: &str, is_known: impl FnOnce(&str) -> bool) -> bool {
    name != DOCUMENT_KEY
        && name != crate::nodedb::trait_impl::DOC_CAS_VERSION_FIELD
        && (primary_key.is_empty() || name != primary_key)
        && name != TS_SYSTEM
        && name != TS_VALID_FROM
        && name != TS_VALID_UNTIL
        && !is_known(name)
}

/// Prepare a `Namespace::Meta` write appending absent `'any'` fields for
/// `collection` and bumping `descriptor_version`.
///
/// Returns `Ok(None)` when `names` adds no absent field or when `collection`
/// is reserved, strict, columnar, KV, or vector-primary.
pub(crate) async fn prepare_meta_infer_op<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    names: &[String],
) -> Result<Option<(WriteOp, u64)>, LiteError> {
    if names.is_empty() || is_reserved_collection(collection) {
        return Ok(None);
    }
    if engine.strict.schema(collection).is_some() || {
        #[cfg(feature = "columnar")]
        {
            engine.columnar.schema(collection)?.is_some()
        }
        #[cfg(not(feature = "columnar"))]
        {
            false
        }
    } {
        return Ok(None);
    }
    let existing = super::cache::read_meta(&*engine.storage, collection).await?;
    let meta = match existing {
        Some(meta) => {
            let Some(updated) = build_updated_meta(collection, meta, names)? else {
                return Ok(None);
            };
            updated
        }
        None => {
            let mut absent = BTreeSet::new();
            for name in names {
                if is_inferable_field(name, DOCUMENT_KEY, |_| false) {
                    absent.insert(name.as_str());
                }
            }
            if absent.is_empty() {
                return Ok(None);
            }
            let bitemporal =
                crate::engine::document::history::ops::is_bitemporal(&*engine.storage, collection)
                    .await?;
            CollectionMeta {
                name: collection.to_owned(),
                collection_type: "document".to_owned(),
                created_at_ms: crate::runtime::now_millis(),
                fields: absent
                    .into_iter()
                    .map(|name| (name.to_owned(), UNTYPED_DECLARED_TYPE.to_string()))
                    .collect(),
                config_json: None,
                descriptor_json: None,
                bitemporal,
                crdt: false,
                descriptor_version: 2,
                type_guards: Vec::new(),
            }
        }
    };
    let new_version = meta.descriptor_version;
    let value = sonic_rs::to_vec(&meta).map_err(|error| LiteError::Serialization {
        detail: format!("serialize collection metadata '{collection}': {error}"),
    })?;
    Ok(Some((
        WriteOp::Put {
            ns: Namespace::Meta,
            key: format!("collection:{collection}").into_bytes(),
            value,
        },
        new_version,
    )))
}

fn build_updated_meta(
    collection: &str,
    mut meta: CollectionMeta,
    names: &[String],
) -> Result<Option<CollectionMeta>, LiteError> {
    let parsed = super::rules::ParsedDescriptor::parse(collection, &meta)?;
    if !parsed.schemaless || parsed.vector_primary {
        return Ok(None);
    }
    let primary_key = parsed.primary_key(&meta.fields);
    let mut absent = BTreeSet::new();
    for name in names {
        if is_inferable_field(name, primary_key, |n| {
            meta.fields.iter().any(|(existing, _)| existing == n)
        }) {
            absent.insert(name.as_str());
        }
    }
    if absent.is_empty() {
        return Ok(None);
    }
    for name in absent {
        meta.fields
            .push((name.to_owned(), UNTYPED_DECLARED_TYPE.to_string()));
    }
    let descriptor = parsed.descriptor;
    let base_version = descriptor
        .as_ref()
        .map_or(meta.descriptor_version, |d| {
            meta.descriptor_version.max(d.descriptor_version)
        })
        .max(1);
    let new_version = base_version.saturating_add(1);
    meta.descriptor_version = new_version;
    if let Some(mut descriptor) = descriptor {
        descriptor.fields = meta.fields.clone();
        descriptor.descriptor_version = new_version;
        let json = sonic_rs::to_string(&descriptor).map_err(|error| LiteError::Serialization {
            detail: format!("serialize collection descriptor '{collection}': {error}"),
        })?;
        meta.descriptor_json = Some(json);
    }
    Ok(Some(meta))
}

/// Prepare metadata updates for every `(collection, names)` entry that adds
/// absent fields, append them to `source.writes`, and chain one finalizer.
/// Returns whether any update was attached.
pub(crate) async fn attach_inferred_meta<S: StorageEngine, P: PreparedSourcePublication>(
    engine: &LiteQueryEngine<S>,
    source: &mut OwnedSourceCommit<S, P>,
    collections: &[(&str, Vec<String>)],
) -> Result<bool, LiteError> {
    let mut updates = Vec::new();
    for (collection, names) in collections {
        if let Some((op, version)) = prepare_meta_infer_op(engine, collection, names).await? {
            source.writes.push(op);
            updates.push(((*collection).to_owned(), version));
        }
    }
    if updates.is_empty() {
        return Ok(false);
    }
    source.chain_finalizer(Box::new(SchemaInferenceFinalizer::new(engine, updates)));
    Ok(true)
}

/// Refreshes cached field rules and `LiteQueryEngine::schema_versions` after
/// a durable batch containing inferred `CollectionMeta` updates commits.
pub(crate) struct SchemaInferenceFinalizer {
    cache: Arc<FieldRulesCache>,
    schema_versions: Arc<Mutex<HashMap<String, u64>>>,
    updates: Vec<(String, u64)>,
}

impl SchemaInferenceFinalizer {
    pub(crate) fn new<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        updates: Vec<(String, u64)>,
    ) -> Self {
        Self {
            cache: Arc::clone(&engine.field_rule_cache),
            schema_versions: Arc::clone(&engine.schema_versions),
            updates,
        }
    }
}

impl SourceCommitFinalizer for SchemaInferenceFinalizer {
    fn expose(self: Box<Self>, _commit: CommitId) -> PublishNotes {
        let Self {
            cache,
            schema_versions,
            updates,
        } = *self;
        let mut notes = PublishNotes::new();
        notes.after_gate(move || {
            for (collection, version) in updates {
                let _ = cache.forget(&collection);
                let mut versions = schema_versions.lock_or_recover();
                versions
                    .entry(collection)
                    .and_modify(|current| *current = (*current).max(version))
                    .or_insert(version);
            }
        });
        notes
    }

    fn abandon(self: Box<Self>) {}

    fn abort(self: Box<Self>, error: LiteError) -> LiteError {
        error
    }
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Record `version` for `collection` in the in-memory schema version map.
    pub(crate) fn set_schema_version(&self, collection: &str, version: u64) {
        self.schema_versions
            .lock_or_recover()
            .insert(collection.to_owned(), version.max(1));
    }

    /// Remove `collection` from the in-memory schema version map.
    pub(crate) fn remove_schema_version(&self, collection: &str) {
        self.schema_versions.lock_or_recover().remove(collection);
    }

    /// Snapshot every known collection `descriptor_version`.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) fn snapshot_schema_versions(&self) -> HashMap<String, u64> {
        self.schema_versions.lock_or_recover().clone()
    }
}
