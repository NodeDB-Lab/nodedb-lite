//! Collection DDL: create, drop, and list collections with metadata.

use nodedb_types::error::{NodeDbError, NodeDbResult};

use super::super::NodeDbLite;
use super::identity::declaration_marker_key;
use super::reserved::{check_user_collection, is_reserved_collection};
use crate::storage::engine::{StorageEngine, WriteOp};

/// Default `descriptor_version` for persisted metadata written prior to versioning.
fn default_descriptor_version() -> u64 {
    1
}

/// Collection metadata stored in the KV store.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CollectionMeta {
    pub name: String,
    pub collection_type: String,
    pub created_at_ms: u64,
    pub fields: Vec<(String, String)>,
    /// Optional JSON-serialized engine config (e.g., `KvConfig` for KV collections,
    /// `StrictSchema` for strict collections). Empty for schemaless document collections.
    #[serde(default)]
    pub config_json: Option<String>,
    /// Optional JSON-serialized `nodedb_types::sync::wire::CollectionDescriptor`.
    /// Inbound schema announcements and local columnar-family DDL persist this descriptor.
    /// The SQL catalog and outbound sync use its engine, bitemporal flag, and schema.
    /// Local document and KV collection creation leaves this field `None`.
    #[serde(default)]
    pub descriptor_json: Option<String>,
    /// Whether the collection tracks system-time + valid-time versions.
    #[serde(default)]
    pub bitemporal: bool,
    /// Whether the collection was declared with `WITH (crdt=true)`, i.e. its
    /// DML is routed through the CRDT (Loro) path rather than the plain
    /// document path. Announced to Origin in the collection descriptor so the
    /// peer applies the same routing. A declared property, not an inferred one:
    /// Lite's schemaless store happens to be Loro-backed, but that alone does
    /// NOT make a collection CRDT-declared.
    #[serde(default)]
    pub crdt: bool,
    /// Monotonic schema descriptor version, incremented when schemaless writes
    /// infer new `'any'` fields into `fields`.
    #[serde(default = "default_descriptor_version")]
    pub descriptor_version: u64,
    /// Write-time type, requirement, CHECK, and DEFAULT/VALUE rules for
    /// schemaless document collections.
    #[serde(default)]
    pub type_guards: Vec<nodedb_types::TypeGuardFieldDef>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Create a collection with optional schema.
    ///
    /// If the collection already exists, returns Ok (idempotent).
    /// Schema is advisory — documents are schemaless by default.
    pub async fn create_collection(
        &self,
        name: &str,
        fields: &[(String, String)],
    ) -> NodeDbResult<()> {
        check_user_collection(name)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = self
            .create_collection_admitted(guard.permit(), name, fields)
            .await;
        guard.finish(result)
    }

    pub(crate) async fn create_collection_admitted(
        &self,
        _permit: &crate::engine::fts::coordinator::TextMutationPermit,
        name: &str,
        fields: &[(String, String)],
    ) -> NodeDbResult<()> {
        let meta = CollectionMeta {
            name: name.to_string(),
            collection_type: "document".to_string(),
            created_at_ms: crate::runtime::now_millis(),
            fields: fields.to_vec(),
            config_json: None,
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        let key = format!("collection:{name}");
        let bytes = sonic_rs::to_vec(&meta).map_err(|e| NodeDbError::serialization("json", e))?;
        self.storage
            .batch_write(&[
                WriteOp::Put {
                    ns: nodedb_types::Namespace::Meta,
                    key: key.into_bytes(),
                    value: bytes,
                },
                WriteOp::Delete {
                    ns: nodedb_types::Namespace::Meta,
                    key: declaration_marker_key(name),
                },
            ])
            .await?;
        #[cfg(feature = "sql")]
        self.query_engine.forget_field_rules(name)?;
        #[cfg(feature = "sql")]
        self.query_engine.set_schema_version(name, 1);
        self.fts_state.commits.snapshots.bump_structural(name);
        Ok(())
    }

    /// Create a KV collection with typed schema and optional TTL.
    ///
    /// Stores the `KvConfig` as JSON in the collection metadata so that the
    /// KV engine can reconstruct the schema on startup.
    pub async fn create_kv_collection(
        &self,
        name: &str,
        config: &nodedb_types::KvConfig,
    ) -> NodeDbResult<()> {
        check_user_collection(name)?;
        let guard = self.fts_state.admit_mutation().await?;
        let result = self
            .create_kv_collection_admitted(guard.permit(), name, config)
            .await;
        guard.finish(result)
    }

    pub(crate) async fn create_kv_collection_admitted(
        &self,
        _permit: &crate::engine::fts::coordinator::TextMutationPermit,
        name: &str,
        config: &nodedb_types::KvConfig,
    ) -> NodeDbResult<()> {
        let fields: Vec<(String, String)> = config
            .schema
            .columns
            .iter()
            .map(|c| (c.name.clone(), c.column_type.to_string()))
            .collect();

        let config_json =
            sonic_rs::to_string(config).map_err(|e| NodeDbError::serialization("json", e))?;

        let meta = CollectionMeta {
            name: name.to_string(),
            collection_type: "kv".to_string(),
            created_at_ms: crate::runtime::now_millis(),
            fields,
            config_json: Some(config_json),
            descriptor_json: None,
            bitemporal: false,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        };
        let key = format!("collection:{name}");
        let bytes = sonic_rs::to_vec(&meta).map_err(|e| NodeDbError::serialization("json", e))?;
        self.storage
            .batch_write(&[
                WriteOp::Put {
                    ns: nodedb_types::Namespace::Meta,
                    key: key.into_bytes(),
                    value: bytes,
                },
                WriteOp::Delete {
                    ns: nodedb_types::Namespace::Meta,
                    key: declaration_marker_key(name),
                },
            ])
            .await?;
        #[cfg(feature = "sql")]
        self.query_engine.forget_field_rules(name)?;
        #[cfg(feature = "sql")]
        self.query_engine.set_schema_version(name, 1);
        self.fts_state.commits.snapshots.bump_structural(name);
        Ok(())
    }

    /// Synthesize a base document `CollectionMeta` for an implicit CRDT-only
    /// collection — one that exists in CRDT state (created by a document upsert,
    /// a vector insert, or an FTS write, with no explicit `create_collection`)
    /// and therefore has no persisted `collection:` meta. Returns `None` if the
    /// collection is not present in CRDT state (or is a reserved name).
    ///
    /// Mirrors the synthetic entry [`list_collections`](Self::list_collections)
    /// already produces for implicit collections, so the outbound sync announce
    /// path can register such collections on Origin with a base document
    /// descriptor before their overlay (vector/FTS) or document data arrives.
    /// Equivalent to the meta an explicit `create_collection` would persist
    /// (`collection_type = "document"`, no `descriptor_json`).
    pub(crate) fn implicit_collection_meta(&self, name: &str) -> Option<CollectionMeta> {
        implicit_collection_meta_for(&self.crdt, name)
            .ok()
            .flatten()
    }

    /// Drop a collection — deletes all documents and metadata.
    ///
    /// Every document's delete, every key-value row, every index on the
    /// collection, its sparse entries and its metadata commit in one
    /// durable batch before the live state changes. The text index drops
    /// after that batch.
    pub async fn drop_collection(&self, name: &str) -> NodeDbResult<()> {
        check_user_collection(name)?;
        #[cfg(feature = "sql")]
        {
            let guard = self.fts_state.admit_mutation().await?;
            let result = async {
                #[cfg(feature = "fts")]
                self.fts_state
                    .persist_collection_tombstone(&*self.storage, name, guard.permit())
                    .await
                    .map_err(NodeDbError::from)?;
                self.query_engine
                    .drop_document_collection_admitted(
                        guard.permit(),
                        name,
                        crate::query::ddl::engine_meta::collection_meta_deletes(name),
                    )
                    .await?;
                Ok(())
            }
            .await;
            guard.finish(result)
        }
        #[cfg(not(feature = "sql"))]
        {
            Err(crate::error::LiteError::EngineNotCompiled {
                engine: "sql",
                feature: "sql",
            }
            .into())
        }
    }

    /// Whether `name` is a collection any engine or the catalog knows: a
    /// CRDT (schemaless) collection, a strict or columnar collection, or one
    /// with persisted metadata.
    pub(crate) async fn collection_known(&self, name: &str) -> NodeDbResult<bool> {
        #[cfg(feature = "columnar")]
        let is_columnar = self.columnar.schema(name)?.is_some();
        #[cfg(not(feature = "columnar"))]
        let is_columnar = false;
        if crate::engine::crdt::crdt_view_for_collection(&self.crdt, name)
            .map_err(NodeDbError::from)?
            .has_collection(name)
            || self.strict.schema(name).is_some()
            || is_columnar
        {
            return Ok(true);
        }
        let key = format!("collection:{name}");
        Ok(self
            .storage
            .get(nodedb_types::Namespace::Meta, key.as_bytes())
            .await?
            .is_some())
    }

    /// List all collections.
    pub async fn list_collections(&self) -> NodeDbResult<Vec<CollectionMeta>> {
        let pairs = self
            .storage
            .scan_prefix(nodedb_types::Namespace::Meta, b"collection:")
            .await?;
        let mut result = Vec::new();
        for (_, value) in &pairs {
            if let Ok(meta) = sonic_rs::from_slice::<CollectionMeta>(value) {
                result.push(meta);
            }
        }
        // Also include implicit collections (from CRDT state without explicit DDL).
        let crdt = crate::engine::crdt::crdt_view(&self.crdt).map_err(NodeDbError::from)?;
        let crdt_names = crdt.collection_names();
        let explicit: std::collections::HashSet<String> =
            result.iter().map(|m| m.name.clone()).collect();
        for name in crdt_names {
            if !is_reserved_collection(&name) && !explicit.contains(&name) {
                result.push(CollectionMeta {
                    name,
                    collection_type: "document".to_string(),
                    created_at_ms: 0,
                    fields: Vec::new(),
                    config_json: None,
                    descriptor_json: None,
                    bitemporal: false,
                    crdt: false,
                    descriptor_version: 1,
                    type_guards: Vec::new(),
                });
            }
        }
        Ok(result)
    }
}

/// Load all explicitly-persisted collection metadata as a name→meta map.
///
/// Unlike [`NodeDbLite::list_collections`], this does NOT merge implicit CRDT
/// collections — it returns only the metas durably written under the
/// `collection:` prefix (via `create_collection`, `create_kv_collection`, or
/// inbound schema sync). The SQL catalog uses this snapshot to surface the real
/// engine, bitemporal flag, and columns for DDL/synced collections, while
/// implicit CRDT-only collections still fall through to engine-based detection.
/// Free-function form so callers that hold only an `&S` (e.g. the SQL query
/// engine building its catalog) can reuse the same scan-and-decode logic.
pub(crate) async fn load_persisted_collection_metas<S: StorageEngine>(
    storage: &S,
) -> Result<std::collections::HashMap<String, CollectionMeta>, crate::error::LiteError> {
    let pairs = storage
        .scan_prefix(nodedb_types::Namespace::Meta, b"collection:")
        .await?;
    let mut map = std::collections::HashMap::with_capacity(pairs.len());
    for (_, value) in &pairs {
        if let Ok(meta) = sonic_rs::from_slice::<CollectionMeta>(value) {
            map.insert(meta.name.clone(), meta);
        }
    }
    Ok(map)
}

/// Synthesize a base document [`CollectionMeta`] when `name` exists only in
/// CRDT state and is not reserved.
pub(crate) fn implicit_collection_meta_for(
    crdt: &std::sync::Arc<std::sync::Mutex<crate::engine::crdt::CrdtEngine>>,
    name: &str,
) -> Result<Option<CollectionMeta>, crate::error::LiteError> {
    if is_reserved_collection(name) {
        return Ok(None);
    }
    let crdt = crate::engine::crdt::crdt_view_for_collection(crdt, name)?;
    if !crdt.has_collection(name) {
        return Ok(None);
    }
    Ok(Some(CollectionMeta {
        name: name.to_string(),
        collection_type: "document".to_string(),
        created_at_ms: 0,
        fields: Vec::new(),
        config_json: None,
        descriptor_json: None,
        bitemporal: false,
        crdt: false,
        descriptor_version: 1,
        type_guards: Vec::new(),
    }))
}
