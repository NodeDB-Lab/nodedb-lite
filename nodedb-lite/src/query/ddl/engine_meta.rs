//! Shared persistence of a `CollectionMeta` for typed-engine collections
//! (columnar / timeseries / spatial) created locally on Lite.
//!
//! Document and KV creates already persist their own `CollectionMeta`; the
//! columnar-family engines historically stored their schema only in their own
//! in-process engine registry, so `SyncDelegate::get_collection_meta` found
//! nothing and the outbound `CollectionSchema` announce was skipped — a
//! lite-only columnar/timeseries/spatial collection never registered on Origin.
//!
//! This helper writes a `CollectionMeta` carrying a lossless
//! `descriptor_json` (the full `CollectionDescriptor`) so the announce
//! reconstructs the exact engine type verbatim. String-tag synthesis is exact
//! for `columnar` but lossy for `timeseries` (defaults the time key / interval)
//! and `spatial` (defaults the geometry column), so the descriptor is stored
//! rather than relying on the tag.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
use nodedb_types::columnar::ColumnarProfile;
use nodedb_types::id::DatabaseId;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::{KvConfig, Namespace};

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::collection::ddl::CollectionMeta;
use crate::nodedb::collection::identity::{DECLARATION_RECORDED, declaration_marker_key};
use crate::query::document_ops::field_rules::FieldRulesCache;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::{StorageEngine, WriteOp};
use crate::storage::publish_hook::{CommitId, PublishHook};
use crate::storage::snapshot::SnapshotCore;

struct EngineMetaHook {
    schema_versions: Arc<Mutex<HashMap<String, u64>>>,
    field_rule_cache: Arc<FieldRulesCache>,
    snapshots: Arc<SnapshotCore>,
    name: String,
    persist: bool,
    forget_error: Option<LiteError>,
    ran: bool,
}

impl EngineMetaHook {
    fn new<S: StorageEngine>(engine: &LiteQueryEngine<S>, name: &str, persist: bool) -> Self {
        Self {
            schema_versions: Arc::clone(&engine.schema_versions),
            field_rule_cache: Arc::clone(&engine.field_rule_cache),
            snapshots: Arc::clone(&engine.fts_state.commits.snapshots),
            name: name.to_owned(),
            persist,
            forget_error: None,
            ran: false,
        }
    }
}

impl PublishHook for EngineMetaHook {
    fn at_publish(&mut self, _commit: CommitId) {
        {
            let mut versions = self.schema_versions.lock_or_recover();
            if self.persist {
                versions.insert(self.name.clone(), 1);
            } else {
                versions.remove(&self.name);
            }
        }
        if let Err(error) = self.field_rule_cache.forget(&self.name) {
            self.forget_error = Some(error);
        }
        self.snapshots.bump_structural(&self.name);
        self.ran = true;
    }

    fn ran(&self) -> bool {
        self.ran
    }
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Persist a `CollectionMeta` (with a lossless `descriptor_json`) for a
    /// locally-created typed-engine collection so the sync layer can announce
    /// it to Origin.
    ///
    /// `fields` is the `(name, type)` column list surfaced to the SQL catalog;
    /// `collection_type` is the exact engine type carried in the descriptor.
    /// `declared_primary_key` is every declared key column, in schema order.
    pub(in crate::query) async fn persist_engine_collection_meta(
        &self,
        name: &str,
        collection_type: CollectionType,
        fields: Vec<(String, String)>,
        bitemporal: bool,
        declared_primary_key: Vec<String>,
    ) -> Result<(), LiteError> {
        let ops = engine_collection_meta_ops(
            name,
            collection_type,
            fields,
            bitemporal,
            declared_primary_key,
        )?;
        let mut hook = EngineMetaHook::new(self, name, true);
        self.storage
            .batch_write_published(&ops, &mut hook)
            .await
            .map_err(|e| LiteError::Query(format!("storage: {e}")))?;
        match hook.forget_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }

    /// Remove a typed-engine collection's persisted `CollectionMeta` on drop,
    /// so a later re-create re-announces cleanly.
    pub(in crate::query) async fn remove_engine_collection_meta(
        &self,
        name: &str,
    ) -> Result<(), LiteError> {
        let mut hook = EngineMetaHook::new(self, name, false);
        self.storage
            .batch_write_published(&collection_meta_deletes(name), &mut hook)
            .await
            .map_err(|e| LiteError::Query(format!("storage: {e}")))?;
        match hook.forget_error {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// The deletes of `name`'s persisted `CollectionMeta` and declaration marker.
pub(crate) fn collection_meta_deletes(name: &str) -> Vec<WriteOp> {
    vec![
        WriteOp::Delete {
            ns: nodedb_types::Namespace::Meta,
            key: format!("collection:{name}").into_bytes(),
        },
        WriteOp::Delete {
            ns: nodedb_types::Namespace::Meta,
            key: declaration_marker_key(name),
        },
    ]
}

/// The writes that persist a typed-engine collection's `CollectionMeta`,
/// with a lossless `descriptor_json`, and its declaration marker. They
/// replace any meta stored under `name`.
pub(in crate::query) fn engine_collection_meta_ops(
    name: &str,
    collection_type: CollectionType,
    fields: Vec<(String, String)>,
    bitemporal: bool,
    declared_primary_key: Vec<String>,
) -> Result<Vec<WriteOp>, LiteError> {
    let partition_strategy = PartitionStrategy::default_for_collection_type(&collection_type);
    let collection_type_name = collection_type.to_string();

    let descriptor = CollectionDescriptor {
        // Lite is single-tenant (tenant 1) and single-database; the
        // announced descriptor must carry the same (tenant, database) the
        // synced data lands under on Origin. Data applies under
        // `DatabaseId::DEFAULT`, so any other database makes the
        // registered collection invisible to queries.
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.to_string(),
        collection_type,
        bitemporal,
        // Columnar-family engine collections are never CRDT-declared;
        // `WITH (crdt=true)` is only accepted on document collections.
        crdt: false,
        fields: fields.clone(),
        primary: PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy,
        declared_primary_key,
        descriptor_version: 1,
        added_columns: Vec::new(),
    };

    let descriptor_json = sonic_rs::to_string(&descriptor)
        .map_err(|e| LiteError::Query(format!("serialize descriptor: {e}")))?;

    let meta = crate::nodedb::collection::ddl::CollectionMeta {
        name: name.to_string(),
        collection_type: collection_type_name,
        created_at_ms: crate::runtime::now_millis(),
        fields,
        config_json: None,
        descriptor_json: Some(descriptor_json),
        bitemporal,
        crdt: false,
        descriptor_version: 1,
        type_guards: Vec::new(),
    };

    let key = format!("collection:{name}");
    let bytes = sonic_rs::to_vec(&meta).map_err(|e| LiteError::Query(format!("serialize: {e}")))?;
    Ok(vec![
        WriteOp::Put {
            ns: nodedb_types::Namespace::Meta,
            key: key.into_bytes(),
            value: bytes,
        },
        WriteOp::Put {
            ns: nodedb_types::Namespace::Meta,
            key: declaration_marker_key(name),
            value: DECLARATION_RECORDED.to_vec(),
        },
    ])
}

/// Read and decode persisted `CollectionMeta` for `name` from `Namespace::Meta`.
pub(super) async fn read_collection_meta<S: StorageEngine>(
    storage: &S,
    name: &str,
) -> Result<Option<CollectionMeta>, LiteError> {
    let key = format!("collection:{name}");
    let Some(bytes) = storage.get(Namespace::Meta, key.as_bytes()).await? else {
        return Ok(None);
    };
    sonic_rs::from_slice::<CollectionMeta>(&bytes)
        .map(Some)
        .map_err(|e| LiteError::Internal {
            detail: format!("collection '{name}' metadata is undecodable: {e}"),
        })
}

/// Decode `meta.descriptor_json`, if present.
pub(super) fn decode_descriptor(
    name: &str,
    meta: &CollectionMeta,
) -> Result<Option<CollectionDescriptor>, LiteError> {
    meta.descriptor_json
        .as_deref()
        .map(|json| {
            sonic_rs::from_str::<CollectionDescriptor>(json).map_err(|e| LiteError::Internal {
                detail: format!("collection '{name}' descriptor is undecodable: {e}"),
            })
        })
        .transpose()
}

/// Decode a KV collection's [`KvConfig`] and optional [`CollectionDescriptor`]
/// from `meta`, returning `Ok(None)` when neither JSON field is present.
pub(super) fn decode_kv_config_opt(
    name: &str,
    meta: &CollectionMeta,
) -> Result<Option<(KvConfig, Option<CollectionDescriptor>)>, LiteError> {
    if let Some(desc) = decode_descriptor(name, meta)? {
        let CollectionType::KeyValue(config) = &desc.collection_type else {
            return Err(LiteError::Internal {
                detail: format!("kv collection '{name}' descriptor carries non-kv type"),
            });
        };
        let config = config.clone();
        return Ok(Some((config, Some(desc))));
    }
    let Some(config_json) = meta.config_json.as_deref() else {
        return Ok(None);
    };
    let config = sonic_rs::from_str::<KvConfig>(config_json).map_err(|e| LiteError::Internal {
        detail: format!("kv collection '{name}' config is undecodable: {e}"),
    })?;
    Ok(Some((config, None)))
}

/// Map a [`ColumnarProfile`] onto its engine name string.
pub(super) fn profile_engine_name(profile: &ColumnarProfile) -> &'static str {
    match profile {
        ColumnarProfile::Plain => "columnar",
        ColumnarProfile::Timeseries { .. } => "timeseries",
        ColumnarProfile::Spatial { .. } => "spatial",
    }
}
