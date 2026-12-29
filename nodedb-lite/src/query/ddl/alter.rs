// SPDX-License-Identifier: Apache-2.0

//! DDL handler for `ALTER {TABLE | COLLECTION} <name> ADD [COLUMN] <col_def>`.

use nodedb_types::Namespace;
use nodedb_types::collection::CollectionType;
use nodedb_types::collection_config::PrimaryEngine;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::collection::ddl::CollectionMeta;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

pub(in crate::query) use super::alter_parse::is_alter_add_column;
use super::alter_parse::{
    is_serial_type, leading_type_token, parse_alter_add_column, split_col_def,
};
use super::column_lex::contains_keyword_pair;
use super::engine_meta::{
    decode_descriptor, decode_kv_config_opt, profile_engine_name, read_collection_meta,
};
use super::parser::parse_column_def;
use super::schemaless_columns::{
    check_column_default, check_declared_typmod, check_schemaless_add_column,
};

enum AlterTarget {
    Strict,
    UnsupportedEngine(&'static str),
    Kv,
    Schemaless,
    Missing,
}

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle `ALTER {TABLE | COLLECTION} <name> ADD [COLUMN] <col_def>`.
    pub(in crate::query) async fn handle_alter_add_column(
        &self,
        sql: &str,
    ) -> Result<QueryResult, LiteError> {
        let parsed = parse_alter_add_column(sql)?.ok_or_else(|| {
            LiteError::Query("expected ALTER TABLE/COLLECTION ... ADD [COLUMN]".into())
        })?;
        let table_name = parsed.table_name;
        let col_def_raw = parsed.col_def_raw;
        crate::nodedb::collection::check_user_collection(&table_name)?;

        match self.classify_alter_target(&table_name).await? {
            AlterTarget::Strict => self.alter_add_strict(&table_name, &col_def_raw).await,
            AlterTarget::UnsupportedEngine(engine) => {
                if matches!(engine, "columnar" | "timeseries" | "spatial") {
                    let _ = parse_column_def(&col_def_raw)?;
                }
                Err(LiteError::Unsupported {
                    detail: format!(
                        "ALTER ADD COLUMN is not supported on {engine} collection '{table_name}'"
                    ),
                })
            }
            AlterTarget::Kv => self.alter_add_kv(&table_name, &col_def_raw).await,
            AlterTarget::Schemaless => self.alter_add_schemaless(&table_name, &col_def_raw).await,
            AlterTarget::Missing => Err(LiteError::collection_not_found("collection", &table_name)),
        }
    }

    async fn classify_alter_target(&self, table_name: &str) -> Result<AlterTarget, LiteError> {
        #[cfg(feature = "array")]
        if crate::engine::array::published::array_exists_for_read(&self.array_state, table_name)
            .await?
        {
            return Ok(AlterTarget::UnsupportedEngine("array"));
        }

        let meta = read_collection_meta(&*self.storage, table_name).await?;
        let descriptor = meta
            .as_ref()
            .map(|m| decode_descriptor(table_name, m))
            .transpose()?
            .flatten();

        if descriptor.as_ref().is_some_and(|d| {
            matches!(d.primary, PrimaryEngine::Vector) || d.vector_primary.is_some()
        }) {
            return Ok(AlterTarget::UnsupportedEngine("vector-primary"));
        }

        if self.strict.schema(table_name).is_some()
            || meta
                .as_ref()
                .is_some_and(|m| m.collection_type == "document_strict")
            || descriptor
                .as_ref()
                .is_some_and(|d| d.collection_type.is_strict())
        {
            return Ok(AlterTarget::Strict);
        }

        if let Some(engine) = self
            .columnar_family_name(table_name, meta.as_ref(), descriptor.as_ref())
            .await?
        {
            return Ok(AlterTarget::UnsupportedEngine(engine));
        }

        if meta.as_ref().is_some_and(|m| m.collection_type == "kv")
            || descriptor
                .as_ref()
                .is_some_and(|d| d.collection_type.is_kv())
        {
            return Ok(AlterTarget::Kv);
        }

        if let Some(meta) = &meta {
            if matches!(
                meta.collection_type.as_str(),
                "document" | "document_schemaless"
            ) || descriptor
                .as_ref()
                .is_some_and(|d| d.collection_type.is_schemaless())
            {
                return Ok(AlterTarget::Schemaless);
            }
            return Err(LiteError::Internal {
                detail: format!(
                    "collection '{table_name}' has unknown engine type '{}'",
                    meta.collection_type
                ),
            });
        }

        if self.has_crdt_collection(table_name)? {
            return Ok(AlterTarget::Schemaless);
        }

        Ok(AlterTarget::Missing)
    }

    pub(super) fn has_crdt_collection(&self, table_name: &str) -> Result<bool, LiteError> {
        Ok(
            crate::engine::crdt::crdt_view_for_collection(&self.crdt, table_name)?
                .has_collection(table_name),
        )
    }

    async fn columnar_family_name(
        &self,
        table_name: &str,
        meta: Option<&CollectionMeta>,
        descriptor: Option<&CollectionDescriptor>,
    ) -> Result<Option<&'static str>, LiteError> {
        #[cfg(feature = "columnar")]
        if let Some(profile) = self.columnar.profile(table_name)? {
            return Ok(Some(profile_engine_name(&profile)));
        }
        if let Some(profile) = descriptor.and_then(|d| d.collection_type.columnar_profile()) {
            return Ok(Some(profile_engine_name(profile)));
        }
        Ok(match meta.map(|m| m.collection_type.as_str()) {
            Some("columnar") => Some("columnar"),
            Some("timeseries") => Some("timeseries"),
            Some("spatial") => Some("spatial"),
            _ => None,
        })
    }

    async fn alter_add_strict(
        &self,
        table_name: &str,
        col_def_raw: &str,
    ) -> Result<QueryResult, LiteError> {
        let strict_key = format!("strict_schema:{table_name}");
        let stored = self
            .storage
            .get(Namespace::Meta, strict_key.as_bytes())
            .await?;
        let valid_stored = stored
            .as_deref()
            .is_some_and(|bytes| zerompk::from_msgpack::<StrictSchema>(bytes).is_ok());
        if !valid_stored || self.strict.schema(table_name).is_none() {
            return Err(LiteError::Internal {
                detail: format!(
                    "strict collection '{table_name}' schema is missing or undecodable"
                ),
            });
        }
        let column = parse_column_def(col_def_raw)?;
        self.strict.alter_add_column(table_name, column).await?;
        self.fts_state.commits.snapshots.bump_structural(table_name);
        Ok(alter_ok("strict", table_name))
    }

    async fn alter_add_kv(
        &self,
        table_name: &str,
        col_def_raw: &str,
    ) -> Result<QueryResult, LiteError> {
        let (_, declared_type) = split_col_def(col_def_raw)?;
        if is_serial_type(declared_type) {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "ALTER ADD COLUMN with {} is not supported on kv collection '{table_name}'",
                    leading_type_token(declared_type).to_ascii_uppercase()
                ),
            });
        }
        let mut column = parse_column_def(col_def_raw)?;
        if column.generated_expr.is_some() {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "ALTER ADD COLUMN with GENERATED ALWAYS AS is not supported on kv collection '{table_name}'"
                ),
            });
        }
        if column.primary_key {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "kv collection '{table_name}' does not support adding a second PRIMARY KEY column '{}'",
                    column.name
                ),
            });
        }

        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let mut meta = read_collection_meta(&*self.storage, table_name)
                .await?
                .ok_or_else(|| LiteError::Internal {
                    detail: format!("kv collection '{table_name}' metadata is missing"),
                })?;
            let (mut config, descriptor) =
                decode_kv_config_opt(table_name, &meta)?.ok_or_else(|| LiteError::Internal {
                    detail: format!("kv collection '{table_name}' config is missing"),
                })?;
            if config
                .schema
                .columns
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(&column.name))
            {
                return Err(LiteError::AlreadyExists {
                    detail: format!("column '{}' already exists in '{table_name}'", column.name),
                });
            }

            let new_schema_version = config.schema.version.saturating_add(1);
            column.added_at_version = new_schema_version;
            config.schema.columns.push(column);
            config.schema.version = new_schema_version;

            meta.fields = config
                .schema
                .columns
                .iter()
                .map(|c| (c.name.clone(), c.column_type.to_string()))
                .collect();
            meta.config_json =
                Some(
                    sonic_rs::to_string(&config).map_err(|e| LiteError::Internal {
                        detail: format!("serialize kv config for '{table_name}': {e}"),
                    })?,
                );
            advance_descriptor_meta(table_name, &mut meta, descriptor, |desc| {
                desc.collection_type = CollectionType::KeyValue(config);
            })?;

            persist_collection_meta(&*self.storage, table_name, &meta).await?;
            self.set_schema_version(table_name, meta.descriptor_version);
            self.forget_field_rules(table_name)?;
            self.fts_state.commits.snapshots.bump_structural(table_name);
            Ok(alter_ok("kv", table_name))
        }
        .await;
        guard.finish(result)
    }

    async fn alter_add_schemaless(
        &self,
        table_name: &str,
        col_def_raw: &str,
    ) -> Result<QueryResult, LiteError> {
        let (col_name, declared_type_raw) = split_col_def(col_def_raw)?;
        let declared_type = declared_type_raw.trim();
        if contains_keyword_pair(declared_type, "PRIMARY", "KEY") {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "ALTER ADD COLUMN with PRIMARY KEY is not supported on schemaless collection '{table_name}'"
                ),
            });
        }
        if is_serial_type(declared_type) {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "ALTER ADD COLUMN with {} is not supported on schemaless collection '{table_name}'",
                    leading_type_token(declared_type).to_ascii_uppercase()
                ),
            });
        }
        check_declared_typmod(&col_name, declared_type)?;
        check_column_default(&col_name, declared_type)?;

        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let mut meta = match read_collection_meta(&*self.storage, table_name).await? {
                Some(meta) => meta,
                None => self.materialize_implicit_document_meta(table_name).await?,
            };
            let descriptor = decode_descriptor(table_name, &meta)?;
            if meta
                .fields
                .iter()
                .any(|(existing, _)| existing.eq_ignore_ascii_case(&col_name))
            {
                return Err(LiteError::AlreadyExists {
                    detail: format!("column '{col_name}' already exists in '{table_name}'"),
                });
            }

            let crdt = meta.crdt || descriptor.as_ref().is_some_and(|d| d.crdt);
            check_schemaless_add_column(&meta.fields, &col_name, declared_type, crdt)?;

            meta.fields.push((col_name, declared_type.to_string()));
            advance_descriptor_meta(table_name, &mut meta, descriptor, |_| {})?;

            persist_collection_meta(&*self.storage, table_name, &meta).await?;
            self.forget_field_rules(table_name)?;
            self.set_schema_version(table_name, meta.descriptor_version);
            self.fts_state.commits.snapshots.bump_structural(table_name);
            Ok(alter_ok("document", table_name))
        }
        .await;
        guard.finish(result)
    }

    pub(super) async fn materialize_implicit_document_meta(
        &self,
        table_name: &str,
    ) -> Result<CollectionMeta, LiteError> {
        if !self.has_crdt_collection(table_name)? {
            return Err(LiteError::collection_not_found("collection", table_name));
        }
        let bitemporal =
            crate::engine::document::history::ops::is_bitemporal(&*self.storage, table_name)
                .await?;
        Ok(CollectionMeta {
            name: table_name.to_string(),
            collection_type: "document".to_string(),
            created_at_ms: crate::runtime::now_millis(),
            fields: Vec::new(),
            config_json: None,
            descriptor_json: None,
            bitemporal,
            crdt: false,
            descriptor_version: 1,
            type_guards: Vec::new(),
        })
    }
}

pub(super) fn advance_descriptor_meta(
    table_name: &str,
    meta: &mut CollectionMeta,
    descriptor: Option<CollectionDescriptor>,
    update_type: impl FnOnce(&mut CollectionDescriptor),
) -> Result<(), LiteError> {
    let base_desc_ver = descriptor
        .as_ref()
        .map_or(meta.descriptor_version, |d| {
            meta.descriptor_version.max(d.descriptor_version)
        })
        .max(1);
    meta.descriptor_version = base_desc_ver.saturating_add(1);
    if let Some(mut desc) = descriptor {
        update_type(&mut desc);
        desc.fields = meta.fields.clone();
        desc.descriptor_version = meta.descriptor_version;
        meta.descriptor_json =
            Some(sonic_rs::to_string(&desc).map_err(|e| LiteError::Internal {
                detail: format!("serialize descriptor for '{table_name}': {e}"),
            })?);
    }
    Ok(())
}

fn alter_ok(engine: &str, table_name: &str) -> QueryResult {
    QueryResult {
        columns: vec!["result".into()],
        rows: vec![vec![Value::String(format!(
            "column added to {engine} collection '{table_name}'"
        ))]],
        rows_affected: 0,
        command: None,
    }
}

pub(super) async fn persist_collection_meta<S: StorageEngine>(
    storage: &S,
    name: &str,
    meta: &CollectionMeta,
) -> Result<(), LiteError> {
    let key = format!("collection:{name}");
    let bytes = sonic_rs::to_vec(meta).map_err(|e| LiteError::Internal {
        detail: format!("serialize collection '{name}' metadata: {e}"),
    })?;
    storage.put(Namespace::Meta, key.as_bytes(), &bytes).await
}
