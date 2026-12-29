// SPDX-License-Identifier: Apache-2.0

//! Collection metadata and engine resolution for [`LiteCatalog`].

use nodedb_sql::types::*;
use nodedb_types::collection::CollectionType;
use nodedb_types::columnar::{ColumnarProfile, DocumentMode};
use nodedb_types::sync::wire::CollectionDescriptor;

use crate::error::LiteError;
use crate::nodedb::collection::CollectionMeta;
use crate::storage::engine::StorageEngine;

use super::catalog::LiteCatalog;
use super::catalog_columns::{
    DOCUMENT_KEY, columns_from_columnar_schema, columns_from_fields,
    columns_from_schemaless_fields, columns_from_strict_schema, declared_schemaless_key,
    parse_kv_config, parse_strict_config,
};

impl<S: StorageEngine> LiteCatalog<S> {
    /// The collection named `name`, without its secondary indexes.
    pub(super) fn resolve_collection(
        &self,
        name: &str,
    ) -> Result<Option<CollectionInfo>, LiteError> {
        // Persisted metadata (DDL or synced) is authoritative.
        if let Some(meta) = self.metas.get(name) {
            return self.info_from_meta(name, meta).map(Some);
        }

        // Backward-compat fallback: engine-based detection for collections
        // without persisted metadata (e.g. implicit CRDT-only collections).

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
                vector_indexes: None,
            }));
        }

        // Columnar-family collections surface to the SQL planner as `Columnar`
        // regardless of profile (timeseries/spatial): Lite routes SQL INSERTs
        // through the columnar DML path and the columnar engine applies the
        // profile internally. Columns come from the live engine schema; the
        // bitemporal flag is surfaced from the engine.
        #[cfg(feature = "columnar")]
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
                vector_indexes: None,
            }));
        }

        // CRDT (schemaless) collections: dynamic schema, synthesize an id key.
        let scoped = if self.pin.is_none() {
            crate::storage::snapshot_scope::scoped_pin()
        } else {
            None
        };
        let pin = self.pin.as_deref().or(scoped.as_deref());
        let crdt = crate::engine::crdt::crdt_view_with_pin(pin, &self.crdt, Some(name))?;
        if crdt.has_collection(name) {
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
                vector_indexes: None,
            }));
        }

        Ok(None)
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
        #[cfg(feature = "columnar")]
        {
            Ok(match self.columnar.schema(name)? {
                Some(mut schema) => {
                    if let Some(index) = descriptor.and_then(|descriptor| {
                        crate::nodedb::collection::identity::private_storage_index(
                            descriptor, &schema,
                        )
                    }) {
                        schema.columns.remove(index);
                    }
                    columns_from_columnar_schema(&schema)
                }
                None => (columns_from_fields(fields), None),
            })
        }
        #[cfg(not(feature = "columnar"))]
        {
            let _ = (name, descriptor);
            Ok((columns_from_fields(fields), None))
        }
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
            // to the SQL planner as `Columnar`: Lite plans SQL INSERTs for these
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
            vector_indexes: None,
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
            // "document", "document_schemaless", or anything else -> schemaless,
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
            vector_indexes: None,
        })
    }
}
