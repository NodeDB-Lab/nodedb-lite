// SPDX-License-Identifier: Apache-2.0

use super::UpdateValue;
use super::predicate::{PredicateMutation, PredicateWrite, execute_predicate_coordinated};
use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::{SystemTimeScope, result::QueryResult};

/// Update the collection through one admitted source transaction.
pub async fn bulk_update<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    bulk_update_coordinated(engine, None, collection, updates).await
}

pub(crate) async fn bulk_update_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    execute_predicate_coordinated(
        engine,
        permit,
        PredicateWrite {
            collection,
            filters: &[],
            scope: SystemTimeScope::Current,
            mutation: PredicateMutation::Update(updates, Default::default()),
            options: DocumentWriteOptions::local("UPDATE"),
        },
    )
    .await
}
