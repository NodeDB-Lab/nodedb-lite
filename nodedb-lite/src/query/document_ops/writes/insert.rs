// SPDX-License-Identifier: Apache-2.0

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;

/// Replace a document within one source transaction.
pub async fn point_put<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
) -> Result<QueryResult, LiteError> {
    point_put_coordinated(engine, None, collection, document_id, value_bytes).await
}

pub(crate) async fn point_put_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
) -> Result<QueryResult, LiteError> {
    unit::execute_coordinated(
        engine,
        permit,
        collection,
        vec![DocumentMutation::Put {
            id: document_id.to_owned().into(),
            body: value_bytes.to_vec(),
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("INSERT"),
    )
    .await
}

/// Insert a document, optionally skipping an existing identity.
pub async fn point_insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    point_insert_coordinated(
        engine,
        None,
        collection,
        document_id,
        value_bytes,
        if_absent,
    )
    .await
}

pub(crate) async fn point_insert_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    value_bytes: &[u8],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    unit::execute_coordinated(
        engine,
        permit,
        collection,
        vec![DocumentMutation::Insert {
            id: document_id.to_owned().into(),
            body: value_bytes.to_vec(),
            if_absent,
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("INSERT"),
    )
    .await
}
