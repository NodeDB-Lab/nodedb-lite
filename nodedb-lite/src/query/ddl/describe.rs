// SPDX-License-Identifier: Apache-2.0

//! `DESCRIBE <collection>` handler across Lite engines.

use nodedb_types::columnar::ColumnDef;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::collection::ddl::{CollectionMeta, implicit_collection_meta_for};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::alter_parse::decode_collection_ident;
use super::column_lex::{contains_keyword_pair, parse_default_expr};
use super::engine_meta::{decode_kv_config_opt, profile_engine_name, read_collection_meta};
use super::parser::find_keyword_start;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Handle `DESCRIBE <collection>` across strict, schemaless document,
    /// KV, and columnar-family collections.
    pub(in crate::query) async fn handle_describe_collection(
        &self,
        raw_name: &str,
    ) -> Result<QueryResult, LiteError> {
        let name = decode_collection_ident(raw_name)?;
        crate::nodedb::collection::check_user_collection(&name)?;

        if let Some(schema) = self.strict.schema(&name) {
            return Ok(describe_columns_result(
                &name,
                "document",
                "strict",
                &format!("v{}", schema.version),
                &schema.columns,
            ));
        }

        if let Some(meta) = read_collection_meta(&*self.storage, &name).await? {
            return self.describe_from_meta(&name, &meta).await;
        }

        #[cfg(feature = "columnar")]
        if let Some(schema) = self.columnar.schema(&name)? {
            let engine = self
                .columnar
                .profile(&name)?
                .as_ref()
                .map_or("columnar", profile_engine_name);
            return Ok(describe_columns_result(
                &name,
                engine,
                "",
                &format!("v{}", schema.version),
                &schema.columns,
            ));
        }

        if let Some(meta) = implicit_collection_meta_for(&self.crdt, &name)? {
            return Ok(describe_fields_result(
                &name,
                "document",
                "schemaless",
                &format!("v{}", meta.descriptor_version.max(1)),
                &meta.fields,
            ));
        }

        #[cfg(feature = "array")]
        if crate::engine::array::published::array_exists_for_read(&self.array_state, &name).await? {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "DESCRIBE is not supported on array collection '{name}'; use DESCRIBE ARRAY"
                ),
            });
        }

        Err(LiteError::collection_not_found("collection", &name))
    }

    async fn describe_from_meta(
        &self,
        name: &str,
        meta: &CollectionMeta,
    ) -> Result<QueryResult, LiteError> {
        match meta.collection_type.as_str() {
            "document_strict" => Err(LiteError::Internal {
                detail: format!("strict collection '{name}' schema is missing or unloaded"),
            }),
            "kv" => {
                if let Some((config, _)) = decode_kv_config_opt(name, meta)? {
                    return Ok(describe_columns_result(
                        name,
                        "kv",
                        "",
                        &format!("v{}", config.schema.version),
                        &config.schema.columns,
                    ));
                }
                Ok(describe_fields_result(
                    name,
                    "kv",
                    "",
                    &format!("v{}", meta.descriptor_version.max(1)),
                    &meta.fields,
                ))
            }
            kind @ ("columnar" | "timeseries" | "spatial") => {
                #[cfg(feature = "columnar")]
                if let Some(schema) = self.columnar.schema(name)? {
                    return Ok(describe_columns_result(
                        name,
                        kind,
                        "",
                        &format!("v{}", schema.version),
                        &schema.columns,
                    ));
                }
                Ok(describe_fields_result(
                    name,
                    kind,
                    "",
                    &format!("v{}", meta.descriptor_version.max(1)),
                    &meta.fields,
                ))
            }
            _ => Ok(describe_fields_result(
                name,
                "document",
                "schemaless",
                &format!("v{}", meta.descriptor_version.max(1)),
                &meta.fields,
            )),
        }
    }
}

fn describe_header(name: &str, storage: &str, mode: &str, version: &str) -> Vec<Vec<Value>> {
    vec![
        vec![
            Value::String("__collection".into()),
            Value::String(name.to_string()),
            Value::String(String::new()),
            Value::String(String::new()),
            Value::String(String::new()),
        ],
        vec![
            Value::String("__storage".into()),
            Value::String(storage.to_string()),
            Value::String(mode.to_string()),
            Value::String(String::new()),
            Value::String(version.to_string()),
        ],
    ]
}

fn describe_result(rows: Vec<Vec<Value>>) -> QueryResult {
    QueryResult {
        columns: vec![
            "field".into(),
            "type".into(),
            "nullable".into(),
            "primary_key".into(),
            "default".into(),
        ],
        rows,
        rows_affected: 0,
        command: None,
    }
}

fn describe_columns_result(
    name: &str,
    storage: &str,
    mode: &str,
    version: &str,
    columns: &[ColumnDef],
) -> QueryResult {
    let mut rows = describe_header(name, storage, mode, version);
    rows.reserve(columns.len());
    for col in columns {
        rows.push(vec![
            Value::String(col.name.clone()),
            Value::String(col.column_type.to_string()),
            Value::String(if col.nullable { "YES" } else { "NO" }.into()),
            Value::String(if col.primary_key { "YES" } else { "NO" }.into()),
            Value::String(col.default.clone().unwrap_or_default()),
        ]);
    }
    describe_result(rows)
}

fn describe_fields_result(
    name: &str,
    storage: &str,
    mode: &str,
    version: &str,
    fields: &[(String, String)],
) -> QueryResult {
    let mut rows = describe_header(name, storage, mode, version);
    rows.reserve(fields.len());
    for (field_name, type_text) in fields {
        let type_end = find_keyword_start(type_text);
        let declared_type = type_text[..type_end]
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ");
        let rendered_type = if declared_type.is_empty() {
            type_text.trim().to_string()
        } else {
            declared_type
        };
        let is_pk = contains_keyword_pair(type_text, "PRIMARY", "KEY");
        let is_not_null = is_pk || contains_keyword_pair(type_text, "NOT", "NULL");
        let default = parse_default_expr(type_text, find_keyword_start).unwrap_or_default();
        rows.push(vec![
            Value::String(field_name.clone()),
            Value::String(rendered_type),
            Value::String(if is_not_null { "NO" } else { "YES" }.into()),
            Value::String(if is_pk { "YES" } else { "NO" }.into()),
            Value::String(default),
        ]);
    }
    describe_result(rows)
}
