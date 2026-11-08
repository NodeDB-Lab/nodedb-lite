// SPDX-License-Identifier: Apache-2.0
//! Document-row CRDT ops: `CrdtOp::DocUpsert` and `CrdtOp::DocDelete`.
//!
//! These back `WITH (crdt=true)` document collections, whose SQL DML routes to
//! the CRDT path instead of the plain document path. The Control Plane has no
//! `LoroDoc`, so it ships the row's fields as a JSON object and the executor
//! builds the Loro mutation — the same intent-carrying contract the list ops
//! use.
//!
//! Schemaless scans read deep values from the native Loro store.
//! Writes prepare native state, history, and indexes before one durable commit.

use std::collections::HashMap;

use loro::LoroValue;
use nodedb_physical::physical_plan::CrdtWriteVerb;
use nodedb_physical::physical_plan::document::{ReturningColumns, ReturningSpec};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::nodedb::collection::import::json_to_loro;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::reads::loro_value_to_ndb_value;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Insert-or-replace / partial-update a document row's scalar fields.
///
/// `partial = false` is a full-projection replace: scalar keys absent from
/// `fields_json` are pruned. `partial = true` is UPDATE SET: only the provided
/// fields are written and untouched keys survive. Both semantics live upstream
/// in `nodedb_crdt` (`CrdtState::upsert` vs `CrdtState::set_fields`) — this
/// picks between them rather than reimplementing the prune.
pub async fn handle_doc_upsert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    fields_json: &str,
    partial: bool,
    verb: CrdtWriteVerb,
    returning: Option<&ReturningSpec>,
) -> Result<QueryResult, LiteError> {
    handle_doc_upsert_coordinated(
        engine,
        None,
        DocUpsertRequest {
            collection,
            document_id,
            fields_json,
            partial,
            verb,
            returning,
        },
    )
    .await
}

pub(crate) struct DocUpsertRequest<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    pub fields_json: &'a str,
    pub partial: bool,
    pub verb: CrdtWriteVerb,
    pub returning: Option<&'a ReturningSpec>,
}

pub(crate) async fn handle_doc_upsert_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    request: DocUpsertRequest<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_doc_upsert_admitted(engine, permit, request).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = handle_doc_upsert_admitted(engine, guard.permit(), request).await;
    guard.finish(result)
}

pub(crate) async fn handle_doc_upsert_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    request: DocUpsertRequest<'_>,
) -> Result<QueryResult, LiteError> {
    let DocUpsertRequest {
        collection,
        document_id,
        fields_json,
        partial,
        verb,
        returning,
    } = request;
    let fields = parse_fields(fields_json)?;
    let field_refs: Vec<(&str, LoroValue)> = fields
        .iter()
        .map(|(k, v)| (k.as_str(), v.clone()))
        .collect();

    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        let write = if partial {
            CrdtUnitWrite::SetFields(&field_refs)
        } else {
            CrdtUnitWrite::Upsert(&field_refs)
        };
        history.apply(&mut crdt, collection, &[(document_id, write)])?;
    }
    let result = project_returning(
        history.read_document(collection, document_id),
        document_id,
        returning,
        1,
        verb,
    );
    history.record(engine, collection, [document_id]).await?;
    Ok(result)
}

/// Delete a document row, tombstoning it in the collection's Loro map.
///
/// A RETURNING projection is resolved against the row as it stood BEFORE the
/// delete — afterwards there is nothing left to read.
pub async fn handle_doc_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    returning: Option<&ReturningSpec>,
) -> Result<QueryResult, LiteError> {
    handle_doc_delete_coordinated(engine, None, collection, document_id, returning).await
}

pub(crate) async fn handle_doc_delete_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    document_id: &str,
    returning: Option<&ReturningSpec>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_doc_delete_admitted(engine, permit, collection, document_id, returning)
            .await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result =
        handle_doc_delete_admitted(engine, guard.permit(), collection, document_id, returning)
            .await;
    guard.finish(result)
}

pub(crate) async fn handle_doc_delete_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    document_id: &str,
    returning: Option<&ReturningSpec>,
) -> Result<QueryResult, LiteError> {
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    let pre_delete = if returning.is_some() {
        let crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        crdt.read_document(collection, document_id)
    } else {
        None
    };

    let existed = {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        let existed = crdt.exists(collection, document_id);
        if existed {
            history.apply(
                &mut crdt,
                collection,
                &[(document_id, CrdtUnitWrite::Delete)],
            )?;
        }
        existed
    };
    if existed {
        history.record(engine, collection, [document_id]).await?;
    }

    let affected = u64::from(existed);
    match (returning, pre_delete) {
        (Some(spec), Some(row)) => Ok(rows_from_value(
            &row,
            document_id,
            spec,
            affected,
            Some("DELETE"),
        )),
        (Some(spec), None) => Ok(QueryResult {
            columns: returning_columns(spec),
            rows: Vec::new(),
            rows_affected: affected,
            command: Some("DELETE".into()),
        }),
        (None, _) => Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: affected,
            command: Some("DELETE".into()),
        }),
    }
}

/// Parse the Control-Plane-built `fields_json` object into Loro field values.
fn parse_fields(fields_json: &str) -> Result<Vec<(String, LoroValue)>, LiteError> {
    let parsed: serde_json::Value =
        sonic_rs::from_str(fields_json).map_err(|e| LiteError::BadRequest {
            detail: format!("invalid DocUpsert fields_json: {e}"),
        })?;

    let obj = parsed.as_object().ok_or_else(|| LiteError::BadRequest {
        detail: "DocUpsert fields_json must be a JSON object".to_string(),
    })?;

    Ok(obj
        .iter()
        .map(|(k, v)| (k.clone(), json_to_loro(v)))
        .collect())
}

/// Read the row back and project it for RETURNING, or return a bare count.
fn project_returning(
    row: Option<LoroValue>,
    document_id: &str,
    returning: Option<&ReturningSpec>,
    affected: u64,
    verb: CrdtWriteVerb,
) -> QueryResult {
    let Some(spec) = returning else {
        return QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: affected,
            command: Some(verb.command_tag().into()),
        };
    };

    match row {
        Some(v) => rows_from_value(&v, document_id, spec, affected, Some(verb.command_tag())),
        None => QueryResult {
            columns: returning_columns(spec),
            rows: Vec::new(),
            rows_affected: affected,
            command: Some(verb.command_tag().into()),
        },
    }
}

/// Build the RETURNING result for one row.
///
/// `RETURNING *` sorts all field names, including `id`.
/// Stored IDs retain their type. Missing IDs use the document key.
/// Named projections retain aliases and return `Null` for absent fields.
fn rows_from_value(
    value: &LoroValue,
    document_id: &str,
    spec: &ReturningSpec,
    affected: u64,
    command: Option<&'static str>,
) -> QueryResult {
    let ndb = loro_value_to_ndb_value(value);
    let mut fields = match ndb {
        Value::Object(map) => map,
        other => HashMap::from([("value".to_string(), other)]),
    };
    fields
        .entry("id".to_string())
        .or_insert_with(|| Value::String(document_id.to_string()));

    match &spec.columns {
        ReturningColumns::Star => {
            let mut fields: Vec<_> = fields.into_iter().collect();
            fields.sort_by(|a, b| a.0.cmp(&b.0));
            let (columns, row) = fields.into_iter().unzip();
            QueryResult {
                columns,
                rows: vec![row],
                rows_affected: affected,
                command: command.map(Into::into),
            }
        }
        ReturningColumns::Named(items) => {
            let mut columns = Vec::with_capacity(items.len());
            let mut row = Vec::with_capacity(items.len());
            for item in items {
                columns.push(item.alias.clone().unwrap_or_else(|| item.name.clone()));
                row.push(fields.get(&item.name).cloned().unwrap_or(Value::Null));
            }
            QueryResult {
                columns,
                rows: vec![row],
                rows_affected: affected,
                command: command.map(Into::into),
            }
        }
    }
}

/// Column header for a RETURNING projection with no row to emit.
fn returning_columns(spec: &ReturningSpec) -> Vec<String> {
    match &spec.columns {
        ReturningColumns::Star => Vec::new(),
        ReturningColumns::Named(items) => items
            .iter()
            .map(|item| item.alias.clone().unwrap_or_else(|| item.name.clone()))
            .collect(),
    }
}

#[cfg(test)]
#[path = "doc_row_tests.rs"]
mod tests;
