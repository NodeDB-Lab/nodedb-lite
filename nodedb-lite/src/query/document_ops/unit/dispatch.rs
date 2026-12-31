// SPDX-License-Identifier: Apache-2.0

//! Shared admission for a complete document statement.

use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::policy::{DocumentWritePolicy, RowWritePolicies};
use super::request::{DocumentMutation, DocumentWriteOptions};

pub(crate) async fn execute_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    mutations: Vec<DocumentMutation>,
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return execute_admitted(engine, permit, collection, mutations, options).await;
    }
    check_unit_pressure(engine, collection, &mutations, options.command)?;
    let guard = engine.fts_state.admit_mutation().await?;
    let result = execute_admitted(engine, guard.permit(), collection, mutations, options).await;
    guard.finish(result)
}

pub(crate) async fn execute_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    mutations: Vec<DocumentMutation>,
    options: DocumentWriteOptions<'_>,
) -> Result<QueryResult, LiteError> {
    check_unit_pressure(engine, collection, &mutations, options.command)?;
    refuse_valid_time_only_conflict(collection, &mutations)?;
    let policy = DocumentWritePolicy::compile(collection, options.write_check)?;
    let row_policies = RowWritePolicies::compile(engine, collection)?;
    if super::super::is_strict(engine, collection) {
        refuse_strict_valid_time(collection, &mutations)?;
        super::strict::execute(
            engine,
            permit,
            collection,
            mutations,
            options,
            policy,
            row_policies,
        )
        .await
    } else {
        super::native::execute(
            engine,
            permit,
            collection,
            mutations,
            options,
            policy,
            row_policies,
        )
        .await
    }
}

fn check_unit_pressure<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    mutations: &[DocumentMutation],
    command: &str,
) -> Result<(), LiteError> {
    let has_write = mutations
        .iter()
        .any(|mutation| !matches!(mutation, DocumentMutation::Delete { .. }));
    if !has_write {
        return Ok(());
    }
    let engines: &[nodedb_mem::EngineId] = if super::super::is_strict(engine, collection) {
        &[nodedb_mem::EngineId::DocumentStrict]
    } else {
        &[
            nodedb_mem::EngineId::Crdt,
            nodedb_mem::EngineId::DocumentSchemaless,
        ]
    };
    crate::nodedb::check_write_pressure(&engine.governor, engines, command)
}

/// Refuse an UPSERT whose `DO UPDATE SET` names only valid-time columns.
///
/// Such a clause runs as an update with no field assignment. Every Lite
/// document collection is a CRDT collection, and Origin refuses the clause
/// on one.
fn refuse_valid_time_only_conflict(
    collection: &str,
    mutations: &[DocumentMutation],
) -> Result<(), LiteError> {
    let valid_time_only = mutations.iter().any(|mutation| match mutation {
        DocumentMutation::Upsert {
            on_conflict_updates,
            valid_time,
            ..
        } => on_conflict_updates.is_empty() && !valid_time.on_conflict.is_unchanged(),
        DocumentMutation::Put { .. }
        | DocumentMutation::Insert { .. }
        | DocumentMutation::Update { .. }
        | DocumentMutation::Delete { .. } => false,
    });
    if !valid_time_only {
        return Ok(());
    }
    Err(LiteError::BadRequest {
        detail: format!(
            "UPSERT with ON CONFLICT DO UPDATE on CRDT collection '{collection}' is not \
             supported when it sets only _ts_valid_from or _ts_valid_until; CRDT documents \
             converge via last-writer-wins full replace"
        ),
    })
}

/// Refuse a valid time on strict collection `collection`. A Lite strict
/// row stores no valid interval.
fn refuse_strict_valid_time(
    collection: &str,
    mutations: &[DocumentMutation],
) -> Result<(), LiteError> {
    if !mutations.iter().any(DocumentMutation::names_valid_time) {
        return Ok(());
    }
    Err(LiteError::from(nodedb_sql::SqlError::from(
        nodedb_sql::valid_time::ValidTimeWriteError::UnsupportedTarget {
            collection: collection.to_owned(),
            column: nodedb_types::columnar::schema::TS_VALID_FROM.to_owned(),
            write: "a Lite strict document write",
        },
    )))
}
