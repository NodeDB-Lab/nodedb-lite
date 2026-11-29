// SPDX-License-Identifier: Apache-2.0
//! CRDT LoroMovableList operation handlers: insert, delete, move.
//!
//! Each edit stages in a private candidate and records with its history
//! version and derived entries in one durable commit. The live document
//! changes only after that commit.

use std::collections::HashMap;

use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::engine::crdt::engine::CrdtListEdit;
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::nodedb::convert::owned_loro_fields;
use crate::query::document_ops::field_rules::PreparedFields;
use crate::query::document_ops::history_writes::HistoryWrite;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Insert a block into a document's LoroMovableList at the given index.
///
/// Each of `fields` becomes a field on a new LoroMap container inserted at
/// `index`, with its exact type.
pub async fn handle_list_insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: usize,
    fields: &HashMap<String, Value>,
) -> Result<QueryResult, LiteError> {
    handle_list_insert_coordinated(
        engine,
        None,
        collection,
        document_id,
        list_path,
        index,
        fields,
    )
    .await
}

pub(crate) async fn handle_list_insert_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: usize,
    fields: &HashMap<String, Value>,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_list_insert_admitted(
            engine,
            permit,
            collection,
            document_id,
            list_path,
            index,
            fields,
        )
        .await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = handle_list_insert_admitted(
        engine,
        guard.permit(),
        collection,
        document_id,
        list_path,
        index,
        fields,
    )
    .await;
    guard.finish(result)
}

pub(crate) async fn handle_list_insert_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: usize,
    fields: &HashMap<String, Value>,
) -> Result<QueryResult, LiteError> {
    // A list block is nested inside a row, not a row's declared fields.
    let fields = owned_loro_fields(&PreparedFields::derived_ref(fields))?;
    let edit = CrdtListEdit::Insert {
        list_path,
        index,
        fields: &fields,
    };
    record_list_edit(engine, permit, collection, document_id, edit).await
}

/// Delete a block from a document's LoroMovableList at the given index.
pub async fn handle_list_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: usize,
) -> Result<QueryResult, LiteError> {
    handle_list_delete_coordinated(engine, None, collection, document_id, list_path, index).await
}

pub(crate) async fn handle_list_delete_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: usize,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_list_delete_admitted(
            engine,
            permit,
            collection,
            document_id,
            list_path,
            index,
        )
        .await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = handle_list_delete_admitted(
        engine,
        guard.permit(),
        collection,
        document_id,
        list_path,
        index,
    )
    .await;
    guard.finish(result)
}

pub(crate) async fn handle_list_delete_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    document_id: &str,
    list_path: &str,
    index: usize,
) -> Result<QueryResult, LiteError> {
    let edit = CrdtListEdit::Delete { list_path, index };
    record_list_edit(engine, permit, collection, document_id, edit).await
}

/// Move a block within a document's LoroMovableList from one index to another.
pub async fn handle_list_move<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    list_path: &str,
    from_index: usize,
    to_index: usize,
) -> Result<QueryResult, LiteError> {
    handle_list_move_coordinated(
        engine,
        None,
        collection,
        document_id,
        list_path,
        from_index,
        to_index,
    )
    .await
}

pub(crate) async fn handle_list_move_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    list_path: &str,
    from_index: usize,
    to_index: usize,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return handle_list_move_admitted(
            engine,
            permit,
            collection,
            document_id,
            list_path,
            from_index,
            to_index,
        )
        .await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = handle_list_move_admitted(
        engine,
        guard.permit(),
        collection,
        document_id,
        list_path,
        from_index,
        to_index,
    )
    .await;
    guard.finish(result)
}

pub(crate) async fn handle_list_move_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    document_id: &str,
    list_path: &str,
    from_index: usize,
    to_index: usize,
) -> Result<QueryResult, LiteError> {
    let edit = CrdtListEdit::Move {
        list_path,
        from_index,
        to_index,
    };
    record_list_edit(engine, permit, collection, document_id, edit).await
}

/// Stage `edit` of row `document_id`, then commit it with the row's history
/// version and derived entries. The row keeps its valid interval.
async fn record_list_edit<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    document_id: &str,
    edit: CrdtListEdit<'_>,
) -> Result<QueryResult, LiteError> {
    HistoryWrite::commit_keeping_intervals(
        engine,
        permit,
        collection,
        &[document_id],
        |history, crdt| history.edit_list(crdt, collection, document_id, edit),
    )
    .await?;
    Ok(QueryResult {
        columns: vec![],
        rows: vec![],
        rows_affected: 1,
        command: None,
    })
}

#[cfg(test)]
#[path = "native_commit_tests.rs"]
mod tests;
