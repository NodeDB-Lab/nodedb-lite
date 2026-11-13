// SPDX-License-Identifier: Apache-2.0

//! Shared admission for a complete document statement.

use nodedb_types::result::QueryResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::policy::DocumentWritePolicy;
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
    let policy = DocumentWritePolicy::compile(collection, options.write_check)?;
    if super::super::is_strict(engine, collection) {
        super::strict::execute(engine, permit, collection, mutations, options, policy).await
    } else {
        super::native::execute(engine, permit, collection, mutations, options, policy).await
    }
}
