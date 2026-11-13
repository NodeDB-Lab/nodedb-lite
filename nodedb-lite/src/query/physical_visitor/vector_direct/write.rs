// SPDX-License-Identifier: Apache-2.0
//! The vector-primary insert family: `DirectInsert`, `DirectInsertIfAbsent`,
//! `DirectUpsert`.

use nodedb_physical::physical_plan::{UpdateValue, VectorDirectWriteIntent};
use nodedb_types::result::QueryResult;
use nodedb_types::vector_dtype::VectorStorageDtype;
use nodedb_types::{Surrogate, VectorQuantization};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::adapter::LitePhysicalFut;
use crate::query::document_ops::unit::DocumentWriteOptions;

/// One row of the insert family, as the three ops carry it.
pub(crate) struct DirectWriteArgs {
    pub collection: String,
    pub field: String,
    pub surrogate: Surrogate,
    pub pk_bytes: Vec<u8>,
    pub vector: Vec<f32>,
    pub payload: Vec<u8>,
    pub quantization: VectorQuantization,
    pub storage_dtype: VectorStorageDtype,
    pub intent: VectorDirectWriteIntent,
    /// `ON CONFLICT (pk) DO UPDATE SET` assignments; only `Upsert` carries
    /// any. Empty means whole-row replace.
    pub on_conflict_updates: Vec<(String, UpdateValue)>,
}

#[cfg(test)]
pub(in crate::query::physical_visitor) fn vector_direct_write<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: DirectWriteArgs,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    vector_direct_write_coordinated(engine, None, args)
}

#[cfg(test)]
pub(in crate::query::physical_visitor) fn vector_direct_write_coordinated<
    'a,
    S: StorageEngine + 'a,
>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    args: DirectWriteArgs,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let command = if matches!(args.intent, VectorDirectWriteIntent::Upsert)
        && args.on_conflict_updates.is_empty()
    {
        "UPSERT"
    } else {
        "INSERT"
    };
    vector_direct_batch(
        engine,
        permit,
        vec![args],
        DocumentWriteOptions::local(command),
    )
}

pub(crate) fn vector_direct_batch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    args: Vec<DirectWriteArgs>,
    options: DocumentWriteOptions<'a>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let Some(first) = args.first() else {
        return Ok(Box::pin(async { Ok(QueryResult::empty()) }));
    };
    let collection = first.collection.clone();
    let field = first.field.clone();
    Ok(Box::pin(async move {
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
            super::statement::VectorStatement::Write(args),
            options,
        )
        .await;
        match guard {
            Some(guard) => guard.finish(result),
            None => result,
        }
    }))
}
