// SPDX-License-Identifier: Apache-2.0
//! Physical vector-primary policies and statement dispatch.

use crate::error::LiteError;
use crate::query::document_ops::unit::DocumentWriteOptions;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::adapter::LitePhysicalFut;
use crate::query::physical_visitor::vector_direct::statement::VectorStatement;
use crate::query::physical_visitor::vector_direct::{
    DirectWriteArgs, vector_direct_batch, vector_direct_mutation,
};
use crate::storage::engine::StorageEngine;
use nodedb_physical::physical_plan::{VectorDirectWriteIntent, VectorOp};
use nodedb_types::RlsWriteCheck;

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &VectorOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let op = op.clone();
    Ok(Box::pin(async move {
        match op {
            VectorOp::DirectInsert {
                collection,
                field,
                surrogate,
                pk_bytes,
                vector,
                payload,
                quantization,
                storage_dtype,
                returning,
                rls_filters,
                ..
            } => {
                let args = DirectWriteArgs {
                    collection: collection.as_str().into(),
                    field,
                    surrogate,
                    pk_bytes,
                    vector,
                    payload,
                    quantization,
                    storage_dtype,
                    intent: VectorDirectWriteIntent::Insert,
                    on_conflict_updates: Vec::new(),
                };
                vector_direct_batch(
                    engine,
                    permit,
                    vec![args],
                    DocumentWriteOptions {
                        returning: returning.as_ref(),
                        sql_returning: None,
                        read_filters: &rls_filters,
                        write_check: &RlsWriteCheck::NoPolicyApplies,
                        command: "INSERT",
                    },
                )?
                .await
            }
            VectorOp::DirectInsertIfAbsent {
                collection,
                field,
                surrogate,
                pk_bytes,
                vector,
                payload,
                quantization,
                storage_dtype,
                returning,
                rls_filters,
                ..
            } => {
                let args = DirectWriteArgs {
                    collection: collection.as_str().into(),
                    field,
                    surrogate,
                    pk_bytes,
                    vector,
                    payload,
                    quantization,
                    storage_dtype,
                    intent: VectorDirectWriteIntent::InsertIfAbsent,
                    on_conflict_updates: Vec::new(),
                };
                vector_direct_batch(
                    engine,
                    permit,
                    vec![args],
                    DocumentWriteOptions {
                        returning: returning.as_ref(),
                        sql_returning: None,
                        read_filters: &rls_filters,
                        write_check: &RlsWriteCheck::NoPolicyApplies,
                        command: "INSERT",
                    },
                )?
                .await
            }
            VectorOp::DirectUpsert {
                collection,
                field,
                surrogate,
                pk_bytes,
                vector,
                payload,
                quantization,
                storage_dtype,
                returning,
                rls_filters,
                on_conflict_updates,
                rls_write_check,
                ..
            } => {
                let command = if on_conflict_updates.is_empty() {
                    "UPSERT"
                } else {
                    "INSERT"
                };
                let args = DirectWriteArgs {
                    collection: collection.as_str().into(),
                    field,
                    surrogate,
                    pk_bytes,
                    vector,
                    payload,
                    quantization,
                    storage_dtype,
                    intent: VectorDirectWriteIntent::Upsert,
                    on_conflict_updates,
                };
                vector_direct_batch(
                    engine,
                    permit,
                    vec![args],
                    DocumentWriteOptions {
                        returning: returning.as_ref(),
                        sql_returning: None,
                        read_filters: &rls_filters,
                        write_check: &rls_write_check,
                        command,
                    },
                )?
                .await
            }
            VectorOp::DirectDelete {
                collection,
                field,
                targets,
                returning,
                rls_filters,
                rls_write_check,
            } => {
                vector_direct_mutation(
                    engine,
                    permit,
                    collection.as_str().into(),
                    field,
                    VectorStatement::Delete(targets),
                    DocumentWriteOptions {
                        returning: returning.as_ref(),
                        sql_returning: None,
                        read_filters: &rls_filters,
                        write_check: &rls_write_check,
                        command: "DELETE",
                    },
                )
                .await
            }
            VectorOp::DirectUpdate {
                collection,
                field,
                targets,
                new_vector,
                payload_patch,
                returning,
                rls_filters,
                rls_write_check,
                ..
            } => {
                vector_direct_mutation(
                    engine,
                    permit,
                    collection.as_str().into(),
                    field,
                    VectorStatement::Update {
                        targets,
                        vector: new_vector,
                        patch: payload_patch,
                    },
                    DocumentWriteOptions {
                        returning: returning.as_ref(),
                        sql_returning: None,
                        read_filters: &rls_filters,
                        write_check: &rls_write_check,
                        command: "UPDATE",
                    },
                )
                .await
            }
            VectorOp::DirectTruncate {
                collection,
                field,
                restart_identity,
            } => {
                let collection = collection.as_str();
                let result = vector_direct_mutation(
                    engine,
                    permit,
                    collection.into(),
                    field,
                    VectorStatement::Truncate,
                    DocumentWriteOptions::local("TRUNCATE"),
                )
                .await?;
                crate::query::truncate::restart_identity_under(
                    engine,
                    permit,
                    collection,
                    restart_identity,
                )?;
                Ok(result)
            }
            VectorOp::Search { .. }
            | VectorOp::Insert { .. }
            | VectorOp::BatchInsert { .. }
            | VectorOp::MultiSearch { .. }
            | VectorOp::Delete { .. }
            | VectorOp::DeleteBySurrogate { .. }
            | VectorOp::SetParams { .. }
            | VectorOp::DropIndex { .. }
            | VectorOp::QueryStats { .. }
            | VectorOp::Seal { .. }
            | VectorOp::CompactIndex { .. }
            | VectorOp::Rebuild { .. }
            | VectorOp::SparseInsert { .. }
            | VectorOp::SparseSearch { .. }
            | VectorOp::SparseDelete { .. }
            | VectorOp::MultiVectorInsert { .. }
            | VectorOp::MultiVectorDelete { .. }
            | VectorOp::MultiVectorScoreSearch { .. }
            | VectorOp::DirectBatchWrite { .. }
            | VectorOp::ResolveDirectWrite(_)
            | VectorOp::ResolvedDirectWrite { .. } => Err(LiteError::BadRequest {
                detail: "vector direct dispatch received a non-direct operation".into(),
            }),
        }
    }))
}
