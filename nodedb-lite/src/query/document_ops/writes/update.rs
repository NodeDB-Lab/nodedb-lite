// SPDX-License-Identifier: Apache-2.0

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::LiteError;
use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;
use nodedb_types::result::QueryResult;

use super::UpdateValue;

pub async fn point_update<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    document_id: &str,
    updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    point_update_coordinated(engine, None, collection, document_id, updates).await
}

pub(crate) async fn point_update_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    collection: &str,
    document_id: &str,
    updates: &[(String, UpdateValue)],
) -> Result<QueryResult, LiteError> {
    unit::execute_coordinated(
        engine,
        permit,
        collection,
        vec![DocumentMutation::Update {
            id: document_id.to_owned().into(),
            updates: updates.to_vec(),
            valid_time: Default::default(),
        }],
        DocumentWriteOptions::local("UPDATE"),
    )
    .await
}
