// SPDX-License-Identifier: Apache-2.0

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;

/// Insert all accepted rows in one source transaction.
pub async fn batch_insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    documents: &[(String, Vec<u8>)],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    batch_insert_coordinated(engine, None, collection, documents, if_absent).await
}

fn mutations(documents: &[(String, Vec<u8>)], if_absent: bool) -> Vec<DocumentMutation> {
    documents
        .iter()
        .map(|(id, body)| DocumentMutation::Insert {
            id: id.clone().into(),
            body: body.clone(),
            if_absent,
            valid_time: Default::default(),
        })
        .collect()
}

pub(crate) async fn batch_insert_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    documents: &[(String, Vec<u8>)],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    unit::execute_coordinated(
        engine,
        permit,
        collection,
        mutations(documents, if_absent),
        DocumentWriteOptions::local("INSERT"),
    )
    .await
}
