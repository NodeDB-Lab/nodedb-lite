// SPDX-License-Identifier: Apache-2.0

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;

/// Remove one actual document within one source transaction.
pub async fn point_delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
) -> Result<QueryResult, LiteError> {
    point_delete_coordinated(engine, None, collection, document_id).await
}

pub(crate) async fn point_delete_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
) -> Result<QueryResult, LiteError> {
    unit::execute_coordinated(
        engine,
        permit,
        collection,
        vec![DocumentMutation::Delete {
            id: document_id.to_owned().into(),
        }],
        DocumentWriteOptions::local("DELETE"),
    )
    .await
}
