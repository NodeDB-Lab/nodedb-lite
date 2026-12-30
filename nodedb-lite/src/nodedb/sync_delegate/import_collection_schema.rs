//! Inbound collection-schema registration.
//!
//! Materializes a collection locally from a [`CollectionDescriptor`] announced
//! by the current Origin sync endpoint (opcode `0x13`, `SyncMessageType::CollectionSchema`).
//! Its declared-primary-key field is authoritative. Legacy peer descriptors are unsupported.
//! This is
//! the receive side of collection-schema sync: it create-if-absent registers
//! the collection with the correct engine and persists an authoritative
//! [`CollectionMeta`] so the SQL catalog surfaces the real engine, bitemporal
//! flag, and column schema instead of hardcoded defaults.

use nodedb_types::collection::CollectionType;
use nodedb_types::columnar::{ColumnarProfile, DocumentMode};
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::nodedb::collection::CollectionMeta;
use crate::nodedb::collection::identity::{DECLARATION_RECORDED, declaration_marker_key};
use crate::nodedb::core::NodeDbLite;
use crate::storage::engine::{StorageEngine, WriteOp};

impl<S: StorageEngine> NodeDbLite<S> {
    /// Materialize a local collection from an Origin [`CollectionDescriptor`],
    /// or apply a newer compatible version of its metadata.
    ///
    /// - Absent: materializes engine state and persists [`CollectionMeta`].
    /// - Present with `descriptor.descriptor_version <= existing.descriptor_version`:
    ///   no-op so existing local state is never clobbered.
    /// - Present with `descriptor.descriptor_version > existing.descriptor_version`
    ///   and a compatible collection type: updates `fields`, `descriptor_json`,
    ///   and `descriptor_version`, persists [`CollectionMeta`], invalidates
    ///   `FieldRulesCache`, and updates the in-memory schema version.
    pub(crate) async fn register_collection_from_descriptor(
        &self,
        descriptor: &CollectionDescriptor,
    ) -> NodeDbResult<()> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let name = descriptor.name.as_str();
            let key = format!("collection:{name}");

            if let Some(existing_bytes) = self
                .storage
                .get(nodedb_types::Namespace::Meta, key.as_bytes())
                .await?
            {
                let mut existing: CollectionMeta = sonic_rs::from_slice(&existing_bytes)
                    .map_err(|e| NodeDbError::serialization("json", e))?;
                if descriptor.descriptor_version <= existing.descriptor_version {
                    return Ok(());
                }
                if !collection_type_compatible(&existing, &descriptor.collection_type) {
                    tracing::warn!(
                        collection = %name,
                        existing = %existing.collection_type,
                        incoming = %descriptor.collection_type.as_str(),
                        "ignoring incompatible collection descriptor update"
                    );
                    return Ok(());
                }
                let descriptor_json = sonic_rs::to_string(descriptor)
                    .map_err(|e| NodeDbError::serialization("json", e))?;
                let version = descriptor.descriptor_version.max(1);
                existing.fields = descriptor.fields.clone();
                existing.descriptor_json = Some(descriptor_json);
                existing.descriptor_version = version;
                if let CollectionType::KeyValue(cfg) = &descriptor.collection_type {
                    existing.config_json = Some(
                        sonic_rs::to_string(cfg)
                            .map_err(|e| NodeDbError::serialization("json", e))?,
                    );
                }
                let bytes = sonic_rs::to_vec(&existing)
                    .map_err(|e| NodeDbError::serialization("json", e))?;
                self.storage
                    .put(nodedb_types::Namespace::Meta, key.as_bytes(), &bytes)
                    .await?;
                #[cfg(feature = "sql")]
                self.query_engine.forget_field_rules(name)?;
                #[cfg(feature = "sql")]
                self.query_engine.set_schema_version(name, version);
                self.fts_state.commits.snapshots.bump_structural(name);
                return Ok(());
            }

            // Per-engine materialization. Exhaustive over `CollectionType` so a new
            // engine variant forces a decision here rather than silently NOP-ing.
            let mut config_json: Option<String> = None;
            match &descriptor.collection_type {
                // Schemaless documents: the CRDT engine creates the collection
                // lazily on first write. Nothing to register engine-side.
                CollectionType::Document(DocumentMode::Schemaless) => {}
                // Strict documents: register the schema with the strict engine so
                // reads/writes and the catalog resolve the real columns. Guard on
                // absence so a partially-materialized prior attempt is tolerated.
                CollectionType::Document(DocumentMode::Strict(schema)) => {
                    if self.strict.schema(name).is_none() {
                        self.strict.create_collection(name, schema.clone()).await?;
                    }
                }
                // Columnar / timeseries / spatial share one storage core and are
                // created lazily on first insert. Persist meta only.
                CollectionType::Columnar(ColumnarProfile::Plain)
                | CollectionType::Columnar(ColumnarProfile::Timeseries { .. })
                | CollectionType::Columnar(ColumnarProfile::Spatial { .. }) => {}
                // Key-Value: reuse the existing KV create path to register the
                // config, then overwrite the meta below with the authoritative one
                // (descriptor_json + bitemporal). One source of truth wins.
                CollectionType::KeyValue(cfg) => {
                    self.create_kv_collection_admitted(guard.permit(), name, cfg)
                        .await?;
                    config_json = Some(
                        sonic_rs::to_string(cfg)
                            .map_err(|e| NodeDbError::serialization("json", e))?,
                    );
                }
            }

            let descriptor_json = sonic_rs::to_string(descriptor)
                .map_err(|e| NodeDbError::serialization("json", e))?;

            let version = descriptor.descriptor_version.max(1);
            let meta = CollectionMeta {
                name: name.to_string(),
                collection_type: descriptor.collection_type.as_str().to_string(),
                created_at_ms: crate::runtime::now_millis(),
                fields: descriptor.fields.clone(),
                config_json,
                descriptor_json: Some(descriptor_json),
                bitemporal: descriptor.bitemporal,
                crdt: descriptor.crdt,
                descriptor_version: version,
                type_guards: Vec::new(),
            };
            let bytes =
                sonic_rs::to_vec(&meta).map_err(|e| NodeDbError::serialization("json", e))?;
            let mut writes = vec![WriteOp::Put {
                ns: nodedb_types::Namespace::Meta,
                key: key.into_bytes(),
                value: bytes,
            }];
            if matches!(descriptor.collection_type, CollectionType::Columnar(_)) {
                writes.push(WriteOp::Put {
                    ns: nodedb_types::Namespace::Meta,
                    key: declaration_marker_key(name),
                    value: DECLARATION_RECORDED.to_vec(),
                });
            }
            self.storage.batch_write(&writes).await?;
            #[cfg(feature = "sql")]
            self.query_engine.forget_field_rules(name)?;
            #[cfg(feature = "sql")]
            self.query_engine.set_schema_version(name, version);
            self.fts_state.commits.snapshots.bump_structural(name);
            Ok(())
        }
        .await;
        guard.finish(result)
    }
}

fn collection_type_compatible(existing: &CollectionMeta, incoming: &CollectionType) -> bool {
    match existing.collection_type.as_str() {
        "document" | "document_schemaless" => incoming.is_schemaless(),
        "document_strict" => incoming.is_strict(),
        "columnar" => incoming.is_plain_columnar(),
        "timeseries" => incoming.is_timeseries(),
        "spatial" => incoming.is_spatial(),
        "kv" => incoming.is_kv(),
        _ => false,
    }
}

#[cfg(all(test, feature = "columnar", feature = "sql"))]
mod tests {
    use nodedb_types::collection::CollectionType;
    use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::id::DatabaseId;
    use nodedb_types::sync::wire::CollectionDescriptor;

    use crate::PagedbStorageMem;
    use crate::nodedb::core::NodeDbLite;

    async fn make_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open(storage).await.unwrap()
    }

    fn base_descriptor(name: &str, ct: CollectionType, bitemporal: bool) -> CollectionDescriptor {
        CollectionDescriptor {
            tenant_id: 1,
            database_id: DatabaseId::new(1),
            name: name.into(),
            collection_type: ct,
            bitemporal,
            crdt: false,
            fields: vec![("email".into(), "TEXT".into())],
            primary: PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: PartitionStrategy::default(),
            declared_primary_key: Vec::new(),
            descriptor_version: 1,
            added_columns: Vec::new(),
        }
    }

    fn strict_schema() -> StrictSchema {
        StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("name", ColumnType::String),
        ])
        .unwrap()
    }

    fn kv_type() -> CollectionType {
        let schema = StrictSchema::new(vec![
            ColumnDef::required("k", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("v", ColumnType::Bytes),
        ])
        .unwrap();
        CollectionType::kv(schema)
    }

    async fn meta_of(
        db: &NodeDbLite<PagedbStorageMem>,
        name: &str,
    ) -> crate::nodedb::collection::CollectionMeta {
        let metas =
            crate::nodedb::collection::ddl::load_persisted_collection_metas(db.storage.as_ref())
                .await
                .unwrap();
        metas.get(name).cloned().expect("meta persisted")
    }

    #[tokio::test]
    async fn apply_strict_persists_real_meta() {
        let db = make_db().await;
        let desc = base_descriptor("s", CollectionType::strict(strict_schema()), true);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let meta = meta_of(&db, "s").await;
        assert_eq!(meta.collection_type, "document_strict");
        assert!(meta.bitemporal);
        // descriptor_json round-trips back to the same descriptor.
        let dj = meta.descriptor_json.expect("descriptor_json set");
        let back: CollectionDescriptor = sonic_rs::from_str(&dj).unwrap();
        assert_eq!(back, desc);
        // Strict engine now holds the real schema.
        assert!(db.strict.schema("s").is_some());
    }

    #[tokio::test]
    async fn apply_kv_persists_config_and_descriptor() {
        let db = make_db().await;
        let desc = base_descriptor("k", kv_type(), false);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let meta = meta_of(&db, "k").await;
        assert_eq!(meta.collection_type, "kv");
        assert!(!meta.bitemporal);
        assert!(meta.config_json.is_some());
        assert!(meta.descriptor_json.is_some());
    }

    #[tokio::test]
    async fn apply_schemaless_persists_meta() {
        let db = make_db().await;
        let desc = base_descriptor("d", CollectionType::document(), false);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let meta = meta_of(&db, "d").await;
        assert_eq!(meta.collection_type, "document_schemaless");
        assert!(!meta.bitemporal);
    }

    #[tokio::test]
    async fn apply_columnar_bitemporal_persists_meta() {
        let db = make_db().await;
        let desc = base_descriptor("c", CollectionType::columnar(), true);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let meta = meta_of(&db, "c").await;
        assert_eq!(meta.collection_type, "columnar");
        assert!(meta.bitemporal);
    }

    #[tokio::test]
    async fn fresh_columnar_descriptor_accepts_local_implicit_identity_inserts() {
        use nodedb_types::Value;
        use nodedb_types::columnar::{ColumnarProfile, ColumnarSchema};

        let db = make_db().await;
        let mut descriptor = base_descriptor("metrics", CollectionType::columnar(), false);
        descriptor.fields = vec![
            ("id".into(), "TEXT".into()),
            ("value".into(), "BIGINT".into()),
        ];
        db.register_collection_from_descriptor(&descriptor)
            .await
            .expect("descriptor");
        // Columnar sync registers metadata before its first row materializes the schema.
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String)
                .with_primary_key()
                .with_default("UUID_V7"),
            ColumnDef::nullable("value", ColumnType::Int64),
        ])
        .expect("schema");
        db.columnar
            .create_collection("metrics", schema, ColumnarProfile::Plain, false)
            .await
            .expect("materialize");
        db.query_engine
            .execute_sql("INSERT INTO metrics (value) VALUES (1)")
            .await
            .expect("omitted identity");
        db.query_engine
            .execute_sql("INSERT INTO metrics (id, value) VALUES (NULL, 2)")
            .await
            .expect("NULL identity");
        let rows = db.columnar.list_rows("metrics").await.expect("rows");
        assert_eq!(rows.len(), 2);
        assert_ne!(rows[0][0], rows[1][0]);
        assert!(
            rows.iter()
                .all(|row| matches!(&row[0], Value::String(id) if !id.is_empty()))
        );
    }

    #[tokio::test]
    async fn apply_is_idempotent_and_never_clobbers() {
        let db = make_db().await;
        let desc = base_descriptor("s", CollectionType::strict(strict_schema()), true);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        // Second apply with a DIFFERENT descriptor must be a no-op: the
        // original meta must survive unchanged (create-only semantics).
        let mut desc2 = desc.clone();
        desc2.bitemporal = false;
        desc2.collection_type = CollectionType::document();
        db.register_collection_from_descriptor(&desc2)
            .await
            .unwrap();

        let meta = meta_of(&db, "s").await;
        assert_eq!(meta.collection_type, "document_strict");
        assert!(meta.bitemporal, "original meta must not be clobbered");
    }

    #[tokio::test]
    async fn higher_descriptor_version_updates_meta_and_invalidates_field_rules_cache() {
        use std::sync::Arc;

        use nodedb_client::NodeDb;
        use nodedb_types::Value;
        use nodedb_types::document::Document;

        let db = make_db().await;
        let desc_v1 = base_descriptor("items", CollectionType::document(), false);
        db.register_collection_from_descriptor(&desc_v1)
            .await
            .unwrap();

        // Populate FieldRulesCache with v1 rules before the schema update.
        let rules_v1 = db.query_engine.field_rules("items").await.unwrap();
        assert!(!rules_v1.known_fields().contains("qty"));
        assert!(rules_v1.is_empty());

        // Higher descriptor_version updates meta and invalidates FieldRulesCache.
        let mut desc_v2 = desc_v1.clone();
        desc_v2.descriptor_version = 2;
        desc_v2.fields = vec![
            ("email".into(), "TEXT".into()),
            ("qty".into(), "INT".into()),
        ];
        db.register_collection_from_descriptor(&desc_v2)
            .await
            .unwrap();

        let meta_v2 = meta_of(&db, "items").await;
        assert_eq!(meta_v2.descriptor_version, 2);
        assert_eq!(meta_v2.fields, desc_v2.fields);
        let decoded_v2: CollectionDescriptor =
            sonic_rs::from_str(meta_v2.descriptor_json.as_deref().unwrap()).unwrap();
        assert_eq!(decoded_v2, desc_v2);
        assert_eq!(
            db.query_engine.snapshot_schema_versions().get("items"),
            Some(&2)
        );

        let rules_v2 = db.query_engine.field_rules("items").await.unwrap();
        assert!(!Arc::ptr_eq(&rules_v1, &rules_v2));
        assert!(rules_v2.known_fields().contains("qty"));

        // Newly declared INT rule takes effect immediately on writes.
        let mut invalid = Document::new("d1");
        invalid.set("qty", Value::String("not_an_int".into()));
        assert!(db.document_put("items", invalid).await.is_err());

        let mut valid = Document::new("d1");
        valid.set("qty", Value::String("42".into()));
        db.document_put("items", valid).await.unwrap();
        let stored = db.document_get("items", "d1").await.unwrap().unwrap();
        assert_eq!(stored.get("qty"), Some(&Value::Integer(42)));

        // Equal and lower descriptor versions stay idempotent.
        let mut desc_equal = desc_v2.clone();
        desc_equal.fields = vec![("other".into(), "TEXT".into())];
        db.register_collection_from_descriptor(&desc_equal)
            .await
            .unwrap();

        let mut desc_lower = desc_v1;
        desc_lower.fields = vec![("stale".into(), "TEXT".into())];
        db.register_collection_from_descriptor(&desc_lower)
            .await
            .unwrap();

        let meta_after = meta_of(&db, "items").await;
        assert_eq!(meta_after.descriptor_version, 2);
        assert_eq!(meta_after.fields, desc_v2.fields);

        // Incompatible collection type with higher version must not clobber.
        let mut desc_incompat = desc_v2.clone();
        desc_incompat.descriptor_version = 3;
        desc_incompat.collection_type = CollectionType::columnar();
        db.register_collection_from_descriptor(&desc_incompat)
            .await
            .unwrap();

        let meta_final = meta_of(&db, "items").await;
        assert_eq!(meta_final.collection_type, "document_schemaless");
        assert_eq!(meta_final.descriptor_version, 2);
        assert_eq!(meta_final.fields, desc_v2.fields);
    }
}
