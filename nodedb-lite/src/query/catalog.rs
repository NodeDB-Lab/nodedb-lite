//! SqlCatalog implementation for Lite.
//!
//! Resolves collection metadata for query planning. Collections that carry
//! persisted metadata (created via DDL or materialized from an inbound sync
//! schema announcement) are surfaced from that metadata so the planner sees the
//! REAL engine, bitemporal flag, and column schema. Collections without
//! persisted metadata (implicit CRDT-only collections) fall through to
//! engine-based detection for backward compatibility.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_array::schema::ArraySchema;
use nodedb_crs::{CrsContext, CustomCrsSet};
use nodedb_sql::catalog::ArrayCatalogView;
use nodedb_sql::types::*;
use nodedb_types::collection::CollectionType;
use nodedb_types::columnar::{ColumnarProfile, DocumentMode};
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::engine::columnar::ColumnarEngine;
use crate::engine::crdt::CrdtEngine;
use crate::engine::strict::StrictEngine;
use crate::error::LiteError;
use crate::index::IndexCatalog;
use crate::nodedb::LockExt;
use crate::nodedb::collection::{CollectionMeta, is_reserved_collection};
use crate::sequence::LiteSequenceRegistry;
use crate::storage::engine::StorageEngine;

use super::catalog_array::array_catalog_view;
use super::catalog_columns::{
    DOCUMENT_KEY, columns_from_columnar_schema, columns_from_fields,
    columns_from_schemaless_fields, columns_from_strict_schema, declared_schemaless_key,
    parse_kv_config, parse_strict_config,
};

/// Catalog adapter for Lite that resolves collections from local engines.
pub struct LiteCatalog<S: StorageEngine> {
    crdt: Arc<Mutex<CrdtEngine>>,
    strict: Arc<StrictEngine<S>>,
    columnar: Arc<ColumnarEngine<S>>,
    /// Snapshot of persisted collection metadata, keyed by name. Loaded by the
    /// query engine (async) before planning, so `get_collection` can surface
    /// the real engine/bitemporal/columns without touching async storage.
    metas: HashMap<String, CollectionMeta>,
    /// Schemas of the arrays the array engine holds, keyed by name and
    /// snapshotted before planning. The array DML and `ALTER ARRAY`
    /// planners check a statement against them. The planner refuses
    /// table-shaped statements such as `TRUNCATE` on an array by name.
    arrays: HashMap<String, ArraySchema>,
    /// Secondary indexes the planner may rewrite equality lookups onto.
    indexes: Option<Arc<IndexCatalog>>,
    /// The user-defined CRSs SRIDs in the statement resolve against, after
    /// the built-in registry misses.
    crs: Arc<CustomCrsSet>,
    /// The first reserved collection the statement named. Planning fails
    /// on it, and [`LiteCatalog::take_reserved`] gives the caller the name.
    reserved: Mutex<Option<String>>,
    /// The sequences `nextval`, `currval` and `setval` read while planning.
    /// `None` refuses every accessor.
    sequences: Option<Arc<LiteSequenceRegistry>>,
}

impl<S: StorageEngine> LiteCatalog<S> {
    pub fn new(
        crdt: Arc<Mutex<CrdtEngine>>,
        strict: Arc<StrictEngine<S>>,
        columnar: Arc<ColumnarEngine<S>>,
        metas: HashMap<String, CollectionMeta>,
    ) -> Self {
        Self {
            crdt,
            strict,
            columnar,
            metas,
            arrays: HashMap::new(),
            indexes: None,
            crs: Arc::new(CustomCrsSet::new()),
            reserved: Mutex::new(None),
            sequences: None,
        }
    }

    /// Resolve sequence accessors against `sequences`.
    pub fn with_sequences(mut self, sequences: Arc<LiteSequenceRegistry>) -> Self {
        self.sequences = Some(sequences);
        self
    }

    /// The registry an accessor reads, or the planner's refusal without one.
    fn sequence_registry(&self) -> Result<&LiteSequenceRegistry, nodedb_sql::SqlError> {
        self.sequences.as_deref().ok_or_else(|| {
            nodedb_sql::SqlError::ObjectNotInPrerequisiteState {
                object: "sequence".into(),
                detail: "sequence access unavailable: this catalog carries no sequence registry"
                    .into(),
            }
        })
    }

    /// The first reserved collection the planned statement named, if any.
    pub(crate) fn take_reserved(&self) -> Option<String> {
        self.reserved.lock_or_recover().take()
    }

    /// Resolve SRIDs against `crs` as well as the built-in registry.
    pub fn with_crs(mut self, crs: Arc<CustomCrsSet>) -> Self {
        self.crs = crs;
        self
    }

    /// Surface the document indexes of `indexes` to the planner.
    pub fn with_indexes(mut self, indexes: Arc<IndexCatalog>) -> Self {
        self.indexes = Some(indexes);
        self
    }

    /// Register the array schemas the planner can see, keyed by name.
    pub fn with_arrays(mut self, arrays: HashMap<String, ArraySchema>) -> Self {
        self.arrays = arrays;
        self
    }

    /// Build a `CollectionInfo` from persisted metadata.
    fn info_from_meta(
        &self,
        name: &str,
        meta: &CollectionMeta,
    ) -> Result<CollectionInfo, LiteError> {
        // Prefer the full serialized descriptor when present (synced collections).
        if let Some(dj) = &meta.descriptor_json
            && let Ok(desc) = sonic_rs::from_str::<CollectionDescriptor>(dj)
        {
            return self.info_from_descriptor(name, &desc);
        }
        // Fallback: derive from the flat meta fields (DDL-created collections).
        self.info_from_meta_strings(name, meta)
    }

    /// Resolve columnar-family columns from the live columnar engine schema
    /// when the collection has been materialized (the ingest planner must
    /// encode against the engine's exact schema); otherwise fall back to the
    /// `(name, type_hint)` field hints carried in the descriptor/meta.
    fn columnar_columns_or_fields(
        &self,
        name: &str,
        fields: &[(String, String)],
        descriptor: Option<&CollectionDescriptor>,
    ) -> Result<(Vec<ColumnInfo>, Option<String>), LiteError> {
        Ok(match self.columnar.schema(name)? {
            Some(mut schema) => {
                if let Some(index) = descriptor.and_then(|descriptor| {
                    crate::nodedb::collection::identity::private_storage_index(descriptor, &schema)
                }) {
                    schema.columns.remove(index);
                }
                columns_from_columnar_schema(&schema)
            }
            None => (columns_from_fields(fields), None),
        })
    }

    /// Build from a full descriptor. Exhaustive over `CollectionType`.
    fn info_from_descriptor(
        &self,
        name: &str,
        desc: &CollectionDescriptor,
    ) -> Result<CollectionInfo, LiteError> {
        let (engine, columns, primary_key) = match &desc.collection_type {
            CollectionType::Document(DocumentMode::Schemaless) => {
                let declared_pk = match desc.declared_primary_key.as_slice() {
                    [key] => Some(key.as_str()),
                    _ => declared_schemaless_key(&desc.fields),
                };
                (
                    EngineType::DocumentSchemaless,
                    columns_from_schemaless_fields(&desc.fields, declared_pk),
                    Some(declared_pk.unwrap_or(DOCUMENT_KEY).into()),
                )
            }
            CollectionType::Document(DocumentMode::Strict(schema)) => {
                // Prefer the freshest in-memory schema (post-ALTER) if present.
                let schema = self.strict.schema(name).unwrap_or_else(|| schema.clone());
                let (cols, pk) = columns_from_strict_schema(&schema);
                (EngineType::DocumentStrict, cols, pk)
            }
            // All columnar-family profiles (plain / timeseries / spatial) surface
            // to the SQL planner as `Columnar`: Lite routes SQL INSERTs for these
            // through the columnar DML path, and the columnar engine applies the
            // timeseries/spatial profile internally. The timeseries-specific
            // ingest path is reserved for the ILP/metric API, not SQL rows, so
            // reporting `Timeseries`/`Spatial` here would misroute SQL inserts.
            // Columns come from the live columnar engine's schema when
            // materialized, else the descriptor's field hints (lazy sync case).
            CollectionType::Columnar(
                ColumnarProfile::Plain
                | ColumnarProfile::Timeseries { .. }
                | ColumnarProfile::Spatial { .. },
            ) => {
                let (columns, primary_key) =
                    self.columnar_columns_or_fields(name, &desc.fields, Some(desc))?;
                (EngineType::Columnar, columns, primary_key)
            }
            CollectionType::KeyValue(cfg) => {
                let (cols, pk) = columns_from_strict_schema(&cfg.schema);
                (EngineType::KeyValue, cols, pk)
            }
        };
        Ok(CollectionInfo {
            name: name.into(),
            engine,
            columns,
            primary_key,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: desc.bitemporal,
            primary: desc.primary,
            vector_primary: desc.vector_primary.clone(),
            partition_strategy: desc.partition_strategy.clone(),
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes: None,
        })
    }

    /// Build from the flat meta strings when no descriptor is stored.
    fn info_from_meta_strings(
        &self,
        name: &str,
        meta: &CollectionMeta,
    ) -> Result<CollectionInfo, LiteError> {
        let (engine, columns, primary_key) = match meta.collection_type.as_str() {
            "document_strict" => {
                let schema = self
                    .strict
                    .schema(name)
                    .or_else(|| parse_strict_config(meta.config_json.as_deref()));
                match schema {
                    Some(s) => {
                        let (cols, pk) = columns_from_strict_schema(&s);
                        (EngineType::DocumentStrict, cols, pk)
                    }
                    None => (
                        EngineType::DocumentStrict,
                        columns_from_fields(&meta.fields),
                        None,
                    ),
                }
            }
            // All columnar-family profiles surface to the SQL planner as
            // `Columnar` (profile applied engine-side; see `info_from_descriptor`).
            "columnar" | "timeseries" | "spatial" => {
                let (columns, primary_key) =
                    self.columnar_columns_or_fields(name, &meta.fields, None)?;
                (EngineType::Columnar, columns, primary_key)
            }
            "kv" => match parse_kv_config(meta.config_json.as_deref()) {
                Some(cfg) => {
                    let (cols, pk) = columns_from_strict_schema(&cfg.schema);
                    (EngineType::KeyValue, cols, pk)
                }
                None => (
                    EngineType::KeyValue,
                    columns_from_fields(&meta.fields),
                    None,
                ),
            },
            // "document", "document_schemaless", or anything else → schemaless,
            // keyed by the declared PRIMARY KEY or `id`.
            _ => {
                let declared_pk = declared_schemaless_key(&meta.fields);
                (
                    EngineType::DocumentSchemaless,
                    columns_from_schemaless_fields(&meta.fields, declared_pk),
                    Some(declared_pk.unwrap_or(DOCUMENT_KEY).into()),
                )
            }
        };
        Ok(CollectionInfo {
            name: name.into(),
            engine,
            columns,
            primary_key,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: meta.bitemporal,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::default(),
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes: None,
        })
    }
}

impl<S: StorageEngine> SqlCatalog for LiteCatalog<S> {
    fn supports_materialized_relation_column_aliases(&self) -> bool {
        false
    }

    fn array_exists(&self, name: &str) -> bool {
        self.arrays.contains_key(name)
    }

    fn lookup_array(&self, name: &str) -> Option<ArrayCatalogView> {
        self.arrays.get(name).map(array_catalog_view)
    }

    fn get_collection(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        name: &str,
    ) -> Result<Option<CollectionInfo>, nodedb_sql::catalog::SqlCatalogError> {
        // A statement never reads or writes a reserved collection. The
        // planner stops here, and the caller reports the recorded name.
        if is_reserved_collection(name) {
            let mut reserved = self.reserved.lock_or_recover();
            if reserved.is_none() {
                *reserved = Some(name.to_string());
            }
            drop(reserved);
            return Err(nodedb_sql::catalog::SqlCatalogError::Unreadable {
                relation: name.into(),
                detail: "the collection is reserved".into(),
            });
        }
        let mut info = self.resolve_collection(name).map_err(|error| {
            nodedb_sql::catalog::SqlCatalogError::Unreadable {
                relation: name.into(),
                detail: error.to_string(),
            }
        })?;
        if let Some(info) = &mut info
            && matches!(
                info.engine,
                EngineType::DocumentSchemaless | EngineType::DocumentStrict
            )
            && let Some(indexes) = &self.indexes
        {
            info.indexes = indexes.planner_specs(name);
        }
        Ok(info)
    }

    fn crs_context(&self) -> CrsContext<'_> {
        CrsContext::new(&self.crs)
    }

    fn sequence_nextval(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Result<i64, nodedb_sql::SqlError> {
        Ok(self.sequence_registry()?.nextval(name)?)
    }

    fn sequence_currval(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        _tenant_id: u64,
        name: &str,
    ) -> Result<i64, nodedb_sql::SqlError> {
        Ok(self.sequence_registry()?.currval(name)?)
    }

    fn sequence_setval(
        &self,
        _database_id: nodedb_types::id::DatabaseId,
        _tenant_id: u64,
        name: &str,
        value: i64,
    ) -> Result<i64, nodedb_sql::SqlError> {
        Ok(self.sequence_registry()?.setval(name, value)?)
    }
}

impl<S: StorageEngine> LiteCatalog<S> {
    /// The engine of collection `name`. `None` when no engine holds it.
    pub(crate) fn engine_of(&self, name: &str) -> Result<Option<EngineType>, LiteError> {
        Ok(self.resolve_collection(name)?.map(|info| info.engine))
    }

    /// The collection named `name`, without its indexes.
    fn resolve_collection(&self, name: &str) -> Result<Option<CollectionInfo>, LiteError> {
        // Persisted metadata (DDL or synced) is authoritative.
        if let Some(meta) = self.metas.get(name) {
            return self.info_from_meta(name, meta).map(Some);
        }

        // ── Backward-compat fallback: engine-based detection for collections
        // without persisted metadata (e.g. implicit CRDT-only collections). ──

        // Strict collections: surface the real schema, including bitemporal.
        if let Some(schema) = self.strict.schema(name) {
            let (columns, pk) = columns_from_strict_schema(&schema);
            return Ok(Some(CollectionInfo {
                name: name.into(),
                engine: EngineType::DocumentStrict,
                columns,
                primary_key: pk,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: schema.bitemporal,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::default(),
                open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
                text_indexes: None,
            }));
        }

        // Columnar-family collections surface to the SQL planner as `Columnar`
        // regardless of profile (timeseries/spatial): Lite routes SQL INSERTs
        // through the columnar DML path and the columnar engine applies the
        // profile internally. Columns come from the live engine schema; the
        // bitemporal flag is surfaced from the engine.
        if let Some(schema) = self.columnar.schema(name)? {
            let (columns, primary_key) = columns_from_columnar_schema(&schema);
            return Ok(Some(CollectionInfo {
                name: name.into(),
                engine: EngineType::Columnar,
                columns,
                primary_key,
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: self.columnar.is_bitemporal(name)?,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::default(),
                open_schema: CollectionInfo::open_schema_for(EngineType::Columnar),
                text_indexes: None,
            }));
        }

        // CRDT (schemaless) collections: dynamic schema, synthesize an id key.
        if let Ok(crdt) = self.crdt.lock()
            && crdt.collection_names().iter().any(|n| n == name)
        {
            return Ok(Some(CollectionInfo {
                name: name.into(),
                engine: EngineType::DocumentSchemaless,
                columns: vec![ColumnInfo {
                    name: "id".into(),
                    data_type: SqlDataType::String,
                    nullable: false,
                    is_primary_key: true,
                    default: None,
                    raw_type: None,
                    // A synthesized text key is neither an integer nor a float.
                    int_width: None,
                    float_width: None,
                }],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Document,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::default(),
                open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
                text_indexes: None,
            }));
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::collection::CollectionType;
    use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine};
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
    use nodedb_types::id::DatabaseId;
    use nodedb_types::sync::wire::CollectionDescriptor;

    use super::*;
    use crate::{NodeDbLite, PagedbStorageMem};

    async fn make_db() -> Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open(storage).await.unwrap()
    }

    fn descriptor(name: &str, ct: CollectionType, bitemporal: bool) -> CollectionDescriptor {
        CollectionDescriptor {
            tenant_id: 1,
            database_id: DatabaseId::new(1),
            name: name.into(),
            collection_type: ct,
            bitemporal,
            crdt: false,
            fields: vec![("v".into(), "BIGINT".into())],
            primary: PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: PartitionStrategy::default(),
            declared_primary_key: Vec::new(),
            descriptor_version: 1,
            added_columns: Vec::new(),
        }
    }

    async fn catalog_for(db: &NodeDbLite<PagedbStorageMem>) -> LiteCatalog<PagedbStorageMem> {
        let metas =
            crate::nodedb::collection::ddl::load_persisted_collection_metas(db.storage.as_ref())
                .await
                .unwrap();
        LiteCatalog::new(
            Arc::clone(&db.crdt),
            Arc::clone(&db.strict),
            Arc::clone(&db.columnar),
            metas,
        )
    }

    /// lite#3 repro: a synced strict collection must surface its REAL engine,
    /// bitemporal flag, and columns from persisted metadata — not the old
    /// hardcoded `bitemporal: false` / fake schema. This assertion FAILS
    /// against the pre-fix catalog because that path always returned
    /// `bitemporal: false`.
    #[tokio::test]
    async fn synced_strict_surfaces_real_engine_and_bitemporal() {
        let db = make_db().await;
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("name", ColumnType::String),
        ])
        .unwrap();
        let desc = descriptor("s", CollectionType::strict(schema), true);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let catalog = catalog_for(&db).await;
        let info = catalog
            .get_collection(DatabaseId::new(1), "s")
            .unwrap()
            .expect("collection surfaced");

        assert_eq!(info.engine, EngineType::DocumentStrict);
        assert!(
            info.bitemporal,
            "lite#3: bitemporal must be REAL, not hardcoded false"
        );
        assert_eq!(info.primary_key.as_deref(), Some("id"));
        assert_eq!(info.columns.len(), 2);
        assert_eq!(info.columns[0].name, "id");
    }

    /// A synced timeseries collection surfaces to the SQL planner as `Columnar`
    /// (Lite plans all columnar-family via the columnar path; the profile lives
    /// engine-side) and correctly carries the bitemporal flag from the meta —
    /// even though it is created lazily engine-side (no in-memory schema yet).
    #[tokio::test]
    async fn synced_timeseries_surfaces_engine_from_meta() {
        let db = make_db().await;
        let desc = descriptor("t", CollectionType::timeseries("ts", "1h"), true);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let catalog = catalog_for(&db).await;
        let info = catalog
            .get_collection(DatabaseId::new(1), "t")
            .unwrap()
            .expect("collection surfaced");

        assert_eq!(info.engine, EngineType::Columnar);
        assert!(info.bitemporal);
    }

    /// Regression repro: a locally-created timeseries collection (via
    /// `columnar.create_collection`, the path used by `query/ddl/timeseries.rs`)
    /// has NO persisted `CollectionMeta` — it hits the fallback branch. The
    /// fallback must surface the `Columnar` engine (Lite plans columnar-family
    /// SQL via the columnar path) WITH the engine's real columns, not empty
    /// columns (empty columns broke row resolution / SELECT).
    #[tokio::test]
    async fn fallback_timeseries_surfaces_real_columns() {
        let db = make_db().await;
        let schema = nodedb_types::columnar::ColumnarSchema {
            columns: vec![
                ColumnDef::required("time", ColumnType::Timestamp),
                ColumnDef::nullable("value", ColumnType::Float64),
            ],
            version: 1,
        };
        db.columnar
            .create_collection(
                "metrics",
                schema,
                nodedb_types::columnar::ColumnarProfile::Timeseries {
                    time_key: "time".into(),
                    interval: "1h".into(),
                },
                false,
            )
            .await
            .unwrap();

        // No persisted meta for this collection — confirms the fallback path.
        let metas =
            crate::nodedb::collection::ddl::load_persisted_collection_metas(db.storage.as_ref())
                .await
                .unwrap();
        assert!(!metas.contains_key("metrics"));

        let catalog = catalog_for(&db).await;
        let info = catalog
            .get_collection(DatabaseId::new(1), "metrics")
            .unwrap()
            .expect("collection surfaced");

        assert_eq!(info.engine, EngineType::Columnar);
        assert_eq!(
            info.columns.len(),
            2,
            "timeseries fallback must surface real engine columns, not empty"
        );
        assert_eq!(info.columns[0].name, "time");
        assert_eq!(info.columns[1].name, "value");
    }

    /// A synced KV collection surfaces the KeyValue engine with real columns.
    #[tokio::test]
    async fn synced_kv_surfaces_engine_and_columns() {
        let db = make_db().await;
        let schema = StrictSchema::new(vec![
            ColumnDef::required("k", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("val", ColumnType::Bytes),
        ])
        .unwrap();
        let desc = descriptor("kvc", CollectionType::kv(schema), false);
        db.register_collection_from_descriptor(&desc).await.unwrap();

        let catalog = catalog_for(&db).await;
        let info = catalog
            .get_collection(DatabaseId::new(1), "kvc")
            .unwrap()
            .expect("collection surfaced");

        assert_eq!(info.engine, EngineType::KeyValue);
        assert_eq!(info.primary_key.as_deref(), Some("k"));
        assert_eq!(info.columns.len(), 2);
    }
}
