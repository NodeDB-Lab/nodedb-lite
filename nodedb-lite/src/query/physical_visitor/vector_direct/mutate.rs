// SPDX-License-Identifier: Apache-2.0
//! Vector-primary update and delete statement adapters.

use super::super::adapter::LitePhysicalFut;
use super::statement::VectorStatement;
use crate::error::LiteError;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

pub(crate) fn vector_direct_mutation<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    collection: String,
    field: String,
    statement: VectorStatement,
    options: DocumentWriteOptions<'a>,
) -> LitePhysicalFut<'a> {
    Box::pin(async move {
        let guard = if permit.is_none() {
            Some(engine.fts_state.admit_mutation().await?)
        } else {
            None
        };
        let owned_permit = permit
            .cloned()
            .or_else(|| guard.as_ref().map(|guard| guard.permit().clone()))
            .ok_or_else(|| LiteError::BadRequest {
                detail: "vector statement requires mutation admission".into(),
            })?;
        let result = super::statement::execute(
            engine,
            &owned_permit,
            &collection,
            &field,
            statement,
            options,
        )
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    })
}
