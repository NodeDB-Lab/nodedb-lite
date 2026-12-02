// SPDX-License-Identifier: Apache-2.0
//! Document-row CRDT ops: `CrdtOp::DocUpsert` and `CrdtOp::DocDelete`.
//!
//! These back `WITH (crdt=true)` document collections, whose SQL DML routes to
//! the CRDT path instead of the plain document path. The Control Plane has no
//! `LoroDoc`, so it ships the row's fields as typed values and the executor
//! builds the Loro mutation — the same intent-carrying contract the list ops
//! use. Each field enters Loro through `nodedb_crdt::loro_value`, so it keeps
//! its exact type.
//!
//! Schemaless scans read deep values from the native Loro store.
//! Writes prepare native state, history, and indexes before one durable commit.

use std::collections::HashMap;

#[cfg(test)]
use crate::nodedb::convert::loro_value_to_value;
use loro::LoroValue;
#[cfg(test)]
use nodedb_physical::physical_plan::document::ReturningColumns;
use nodedb_physical::physical_plan::document::ReturningSpec;
use nodedb_physical::physical_plan::{CrdtWriteVerb, ValidTimeChange};
use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::engine::crdt::engine::CrdtUnitWrite;
use crate::error::LiteError;
use crate::nodedb::convert::loro_fields;
use crate::query::document_ops::field_rules::{
    FieldScope, apply_field_rules_ref, new_inferred_names,
};
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::document_ops::policy::native_public_row;
use crate::query::document_ops::returning::project_rows;
use crate::query::document_ops::row_valid_time::RowValidTimes;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Insert-or-replace / partial-update a document row's scalar fields.
///
/// `partial = false` is a full-projection replace: scalar keys absent from
/// `fields` are pruned. `partial = true` is UPDATE SET: only the provided
/// fields are written and untouched keys survive. Both semantics live upstream
/// in `nodedb_crdt` (`CrdtState::upsert` vs `CrdtState::set_fields`) — this
/// picks between them rather than reimplementing the prune.
pub async fn handle_doc_upsert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    fields: &HashMap<String, Value>,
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
            fields,
            partial,
            verb,
            valid_time: ValidTimeChange::default(),
            returning,
        },
    )
    .await
}

pub(crate) struct DocUpsertRequest<'a> {
    pub collection: &'a str,
    pub document_id: &'a str,
    pub fields: &'a HashMap<String, Value>,
    pub partial: bool,
    pub verb: CrdtWriteVerb,
    /// The change the write makes to the row's valid interval. A bound it
    /// leaves unnamed keeps the row's current bound.
    pub valid_time: ValidTimeChange,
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
        fields,
        partial,
        verb,
        valid_time,
        returning,
    } = request;
    let mut history = HistoryWrite::begin(engine, permit, collection).await?;
    let identity_column =
        crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
    let rules = engine.field_rules(collection).await?;
    // A partial write assigns only the fields it carries.
    let assigned: Vec<&str> = if partial && !rules.is_empty() {
        fields.keys().map(String::as_str).collect()
    } else {
        Vec::new()
    };
    let scope = if partial {
        FieldScope::Assigned(&assigned)
    } else {
        FieldScope::Document
    };
    // A partial write merges onto the stored row, which a generated column
    // or typeguard reads.
    let current = if partial && (rules.has_generated() || rules.has_type_guards()) {
        let stored = engine
            .crdt
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?
            .read_document(collection, document_id);
        stored
            .map(|row| native_public_row(document_id, &row, &identity_column))
            .transpose()?
    } else {
        None
    };
    let prior = match &current {
        Some(Value::Object(row)) => Some(row),
        _ => None,
    };
    let prepared = apply_field_rules_ref(&rules, prior, fields, scope, &engine.crs_context())?;
    let inferred = new_inferred_names(&rules, &prepared);
    let field_refs = loro_fields(&prepared)?;
    let mut valid_times = RowValidTimes::new(collection, history.keeps_history());
    let named = valid_times
        .resolve(&*engine.storage, document_id, valid_time)
        .await?;
    {
        let mut crdt = engine.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
        let write = if partial {
            CrdtUnitWrite::SetFields(&field_refs)
        } else {
            CrdtUnitWrite::Upsert(&field_refs)
        };
        history.apply_naming(&mut crdt, collection, &[(document_id, write)], named)?;
    }
    let result = project_returning(
        history.read_document(collection, document_id),
        document_id,
        &identity_column,
        returning,
        1,
        verb.command_tag(),
        &engine.crs_context(),
    )?;
    history
        .record_rows_with_inferred(engine, collection, valid_times.intervals(), inferred)
        .await?;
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
    let identity_column =
        crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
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
    let result = project_returning(
        pre_delete,
        document_id,
        &identity_column,
        returning,
        u64::from(existed),
        "DELETE",
        &engine.crs_context(),
    )?;
    if existed {
        history.record(engine, collection, [document_id]).await?;
    }
    Ok(result)
}

/// Prepare RETURNING before durable source publication.
fn project_returning(
    row: Option<LoroValue>,
    document_id: &str,
    identity_column: &str,
    returning: Option<&ReturningSpec>,
    affected: u64,
    command: &'static str,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<QueryResult, LiteError> {
    let rows = row
        .as_ref()
        .map(|value| native_public_row(document_id, value, identity_column))
        .transpose()?
        .into_iter()
        .collect::<Vec<_>>();
    project_rows(&rows, returning, &[], affected, command, crs)
}

#[cfg(test)]
#[path = "doc_row_tests.rs"]
mod tests;
