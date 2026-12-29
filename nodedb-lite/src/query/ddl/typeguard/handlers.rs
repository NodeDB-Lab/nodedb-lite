// SPDX-License-Identifier: Apache-2.0

//! Execution handlers for typeguard DDL commands.

use nodedb_types::TypeGuardFieldDef;
use nodedb_types::result::QueryResult;
use nodedb_types::sync::wire::CollectionDescriptor;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::collection::ddl::{CollectionMeta, load_persisted_collection_metas};
use crate::nodedb::convert::loro_value_to_document;
use crate::query::document_ops::field_rules::typeguard::{
    compile_type_guards, validate_stored_document,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::alter::{advance_descriptor_meta, persist_collection_meta};
use super::super::engine_meta::{decode_descriptor, read_collection_meta};
use super::parse::TypeGuardStmt;
use super::validate::{validate_field_def, validate_field_defs};

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Execute a parsed typeguard DDL statement.
    pub(in crate::query) async fn handle_typeguard_ddl(
        &self,
        stmt: TypeGuardStmt,
    ) -> Result<QueryResult, LiteError> {
        if let Some(collection) = stmt.collection() {
            crate::nodedb::collection::check_user_collection(collection)?;
        }
        match stmt {
            TypeGuardStmt::Create {
                or_replace,
                collection,
                fields,
            } => {
                self.exec_create_typeguard(or_replace, &collection, fields)
                    .await
            }
            TypeGuardStmt::AlterAdd { collection, field } => {
                self.exec_alter_add_typeguard(&collection, field).await
            }
            TypeGuardStmt::AlterDrop { collection, field } => {
                self.exec_alter_drop_typeguard(&collection, &field).await
            }
            TypeGuardStmt::Drop {
                if_exists,
                collection,
            } => self.exec_drop_typeguard(if_exists, &collection).await,
            TypeGuardStmt::ShowOne { collection } => self.exec_show_typeguard(&collection).await,
            TypeGuardStmt::ShowAll => self.exec_show_typeguards().await,
            TypeGuardStmt::Validate { collection } => {
                self.exec_validate_typeguard(&collection).await
            }
        }
    }

    async fn resolve_schemaless_meta(
        &self,
        collection: &str,
    ) -> Result<Option<CollectionMeta>, LiteError> {
        let is_non_doc = self.strict.schema(collection).is_some();
        #[cfg(feature = "columnar")]
        let is_non_doc = is_non_doc || self.columnar.schema(collection)?.is_some();
        #[cfg(feature = "array")]
        let is_non_doc = is_non_doc
            || crate::engine::array::published::array_exists_for_read(
                &self.array_state,
                collection,
            )
            .await?;
        if is_non_doc {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "typeguards are only supported on schemaless document collections, not '{collection}'"
                ),
            });
        }
        if let Some(meta) = read_collection_meta(&*self.storage, collection).await? {
            if !matches!(
                meta.collection_type.as_str(),
                "document" | "document_schemaless"
            ) {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "typeguards are only supported on schemaless document collections, not '{}'",
                        meta.collection_type
                    ),
                });
            }
            if let Some(desc) = decode_descriptor(collection, &meta)? {
                let is_vector_primary = desc.vector_primary.is_some()
                    || matches!(
                        desc.primary,
                        nodedb_types::collection_config::PrimaryEngine::Vector
                    );
                if !desc.collection_type.is_schemaless() || is_vector_primary {
                    return Err(LiteError::Unsupported {
                        detail: format!(
                            "typeguards are not supported on collection '{collection}'"
                        ),
                    });
                }
            }
            return Ok(Some(meta));
        }
        if self.has_crdt_collection(collection)? {
            return Ok(Some(
                self.materialize_implicit_document_meta(collection).await?,
            ));
        }
        Ok(None)
    }

    async fn require_schemaless_meta(&self, collection: &str) -> Result<CollectionMeta, LiteError> {
        self.resolve_schemaless_meta(collection)
            .await?
            .ok_or_else(|| LiteError::collection_not_found("collection", collection))
    }

    async fn save_typeguard_meta(
        &self,
        collection: &str,
        meta: &mut CollectionMeta,
        descriptor: Option<CollectionDescriptor>,
    ) -> Result<(), LiteError> {
        advance_descriptor_meta(collection, meta, descriptor, |_| {})?;
        persist_collection_meta(&*self.storage, collection, meta).await?;
        self.forget_field_rules(collection)?;
        self.set_schema_version(collection, meta.descriptor_version);
        self.fts_state.commits.snapshots.bump_structural(collection);
        Ok(())
    }

    async fn exec_create_typeguard(
        &self,
        or_replace: bool,
        collection: &str,
        fields: Vec<TypeGuardFieldDef>,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let mut meta = self.require_schemaless_meta(collection).await?;
            let descriptor = decode_descriptor(collection, &meta)?;
            let crdt = meta.crdt || descriptor.as_ref().is_some_and(|d| d.crdt);
            if !or_replace && !meta.type_guards.is_empty() {
                return Err(LiteError::AlreadyExists {
                    detail: format!("typeguard already exists on '{collection}'"),
                });
            }
            validate_field_defs(collection, &fields, crdt)?;
            meta.type_guards = fields;
            self.save_typeguard_meta(collection, &mut meta, descriptor)
                .await?;
            Ok(status_result(format!(
                "typeguard created on '{collection}'"
            )))
        }
        .await;
        guard.finish(result)
    }

    async fn exec_alter_add_typeguard(
        &self,
        collection: &str,
        field: TypeGuardFieldDef,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let mut meta = self.require_schemaless_meta(collection).await?;
            if meta.type_guards.iter().any(|g| g.field == field.field) {
                return Err(LiteError::AlreadyExists {
                    detail: format!(
                        "typeguard field '{}' already exists on '{collection}'",
                        field.field
                    ),
                });
            }
            let descriptor = decode_descriptor(collection, &meta)?;
            let crdt = meta.crdt || descriptor.as_ref().is_some_and(|d| d.crdt);
            validate_field_def(collection, &field, crdt)?;
            meta.type_guards.push(field);
            self.save_typeguard_meta(collection, &mut meta, descriptor)
                .await?;
            Ok(status_result(format!(
                "typeguard altered on '{collection}'"
            )))
        }
        .await;
        guard.finish(result)
    }

    async fn exec_alter_drop_typeguard(
        &self,
        collection: &str,
        field: &str,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let mut meta = self.require_schemaless_meta(collection).await?;
            let Some(pos) = meta.type_guards.iter().position(|g| g.field == field) else {
                return Err(LiteError::UndefinedObject {
                    object: format!("typeguard field '{field}' on '{collection}'"),
                });
            };
            let descriptor = decode_descriptor(collection, &meta)?;
            meta.type_guards.remove(pos);
            self.save_typeguard_meta(collection, &mut meta, descriptor)
                .await?;
            Ok(status_result(format!(
                "typeguard field '{field}' dropped from '{collection}'"
            )))
        }
        .await;
        guard.finish(result)
    }

    async fn exec_drop_typeguard(
        &self,
        if_exists: bool,
        collection: &str,
    ) -> Result<QueryResult, LiteError> {
        let guard = self.fts_state.admit_mutation().await?;
        let result = async {
            let Some(mut meta) = self.resolve_schemaless_meta(collection).await? else {
                if if_exists {
                    return Ok(status_result(format!(
                        "typeguard on '{collection}' did not exist"
                    )));
                }
                return Err(LiteError::collection_not_found("collection", collection));
            };
            if meta.type_guards.is_empty() {
                if if_exists {
                    return Ok(status_result(format!(
                        "typeguard on '{collection}' did not exist"
                    )));
                }
                return Err(LiteError::UndefinedObject {
                    object: format!("typeguard on '{collection}'"),
                });
            }
            let descriptor = decode_descriptor(collection, &meta)?;
            meta.type_guards.clear();
            self.save_typeguard_meta(collection, &mut meta, descriptor)
                .await?;
            Ok(status_result(format!(
                "typeguard dropped on '{collection}'"
            )))
        }
        .await;
        guard.finish(result)
    }

    async fn exec_show_typeguard(&self, collection: &str) -> Result<QueryResult, LiteError> {
        self.fts_state.commits.check_readable()?;
        let meta = self.require_schemaless_meta(collection).await?;
        let rows = meta
            .type_guards
            .iter()
            .map(|guard| {
                vec![
                    Value::String(guard.field.clone()),
                    Value::String(guard.type_expr.clone()),
                    Value::Bool(guard.required),
                    guard
                        .check_expr
                        .as_ref()
                        .map_or(Value::Null, |expr| Value::String(expr.clone())),
                ]
            })
            .collect();
        Ok(QueryResult {
            columns: vec![
                "field".into(),
                "type".into(),
                "required".into(),
                "check".into(),
            ],
            rows,
            rows_affected: 0,
            command: None,
        })
    }

    async fn exec_show_typeguards(&self) -> Result<QueryResult, LiteError> {
        self.fts_state.commits.check_readable()?;
        let metas = load_persisted_collection_metas(&*self.storage)
            .await
            .map_err(|e| LiteError::Query(format!("storage: {e}")))?;
        let mut guarded: Vec<CollectionMeta> = metas
            .into_values()
            .filter(|meta| !meta.type_guards.is_empty())
            .collect();
        guarded.sort_by(|a, b| a.name.cmp(&b.name));
        let rows = guarded
            .into_iter()
            .map(|meta| {
                let fields = meta
                    .type_guards
                    .iter()
                    .map(|g| g.field.as_str())
                    .collect::<Vec<_>>()
                    .join(", ");
                vec![Value::String(meta.name), Value::String(fields)]
            })
            .collect();
        Ok(QueryResult {
            columns: vec!["collection".into(), "fields".into()],
            rows,
            rows_affected: 0,
            command: None,
        })
    }

    async fn exec_validate_typeguard(&self, collection: &str) -> Result<QueryResult, LiteError> {
        self.fts_state.commits.check_readable()?;
        let meta = self.require_schemaless_meta(collection).await?;
        let columns = vec!["document_id".into(), "field".into(), "violation".into()];
        if meta.type_guards.is_empty() {
            return Ok(QueryResult {
                columns,
                rows: Vec::new(),
                rows_affected: 0,
                command: None,
            });
        }
        let guards = compile_type_guards(&meta.type_guards)?;
        let docs = {
            let crdt = crate::engine::crdt::crdt_view_for_collection(&self.crdt, collection)?;
            let mut ids = crdt.list_ids(collection);
            ids.sort();
            ids.into_iter()
                .filter_map(|id| {
                    crdt.read(collection, &id)
                        .map(|val| loro_value_to_document(&id, &val))
                })
                .collect::<Result<Vec<_>, LiteError>>()?
        };
        let crs = self.crs_context();
        let mut rows = Vec::new();
        for doc in docs {
            for (field, violation) in
                validate_stored_document(collection, &guards, &doc.fields, &crs)
            {
                rows.push(vec![
                    Value::String(doc.id.clone()),
                    Value::String(field),
                    Value::String(violation),
                ]);
            }
        }
        Ok(QueryResult {
            columns,
            rows,
            rows_affected: 0,
            command: None,
        })
    }
}

fn status_result(message: String) -> QueryResult {
    QueryResult {
        columns: vec!["result".into()],
        rows: vec![vec![Value::String(message)]],
        rows_affected: 0,
        command: None,
    }
}
