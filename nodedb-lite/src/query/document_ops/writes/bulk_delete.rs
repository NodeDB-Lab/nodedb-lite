// SPDX-License-Identifier: Apache-2.0

use super::predicate::{PredicateMutation, PredicateWrite, execute_predicate_coordinated};
use crate::error::LiteError;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::{SystemTimeScope, result::QueryResult};

/// Delete the collection through one source transaction.
pub async fn bulk_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    execute_predicate_coordinated(
        engine,
        None,
        PredicateWrite {
            collection,
            filters: &[],
            scope: SystemTimeScope::Current,
            mutation: PredicateMutation::Delete,
            options: DocumentWriteOptions::local("DELETE"),
        },
    )
    .await
}
