// SPDX-License-Identifier: Apache-2.0
//! Join-driven document writes for the Lite physical visitor: `UPDATE ...
//! FROM` and `MERGE`.

use nodedb_physical::physical_plan::DocumentOp;

use crate::error::LiteError;
use crate::query::document_ops;
use crate::query::document_ops::unit::{self, DocumentWriteOptions};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::row_source::read_source;

/// The refusal of an op routed here that is not the write it names.
fn not_routed(write: &str) -> LiteError {
    LiteError::BadRequest {
        detail: format!("{write} dispatch received another document operation"),
    }
}

/// Run an `UPDATE ... FROM` op.
pub(super) async fn update_from_join<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: &crate::engine::fts::coordinator::TextMutationPermit,
    op: DocumentOp,
) -> Result<nodedb_types::result::QueryResult, LiteError> {
    let DocumentOp::UpdateFromJoin {
        target_collection,
        source,
        source_alias,
        target_join_col,
        source_join_col,
        updates,
        target_filters,
        target_system_time,
        returning,
        source_rows,
        rls_filters,
        rls_write_check,
        ..
    } = op
    else {
        return Err(not_routed("UPDATE ... FROM"));
    };
    engine
        .field_rules(target_collection.as_str())
        .await?
        .refuse_assigned_generated(updates.iter().map(|(name, _)| name.as_str()))?;
    let sources = read_source(engine, admission, &source, source_rows.as_deref()).await?;
    let targets =
        document_ops::sets::read_documents(engine, target_collection.as_str(), target_system_time)
            .await?;
    let mutations = document_ops::sets::plan_join_rows(
        engine,
        document_ops::sets::JoinRows {
            join: document_ops::sets::DocumentJoin {
                target_collection: target_collection.as_str(),
                source_collection: source.label(),
                source_alias: &source_alias,
                target_join_col: &target_join_col,
                source_join_col: &source_join_col,
                source_time: nodedb_types::SystemTimeScope::Current,
                target_time: target_system_time,
            },
            targets: &targets,
            sources: &sources,
            updates: &updates,
            target_filters: &target_filters,
        },
    )?;
    unit::execute_admitted(
        engine,
        admission,
        target_collection.as_str(),
        mutations,
        DocumentWriteOptions {
            sql_returning: None,
            returning: returning.as_ref(),
            read_filters: &rls_filters,
            write_check: &rls_write_check,
            command: "UPDATE",
        },
    )
    .await
}

/// Run a `MERGE` op.
pub(super) async fn merge<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: &crate::engine::fts::coordinator::TextMutationPermit,
    op: DocumentOp,
) -> Result<nodedb_types::result::QueryResult, LiteError> {
    let DocumentOp::Merge {
        target_collection,
        source,
        source_alias,
        target_join_col,
        source_join_col,
        clauses,
        target_system_time,
        returning,
        source_rows,
        rls_filters,
        rls_write_check,
        ..
    } = op
    else {
        return Err(not_routed("MERGE"));
    };
    engine
        .field_rules(target_collection.as_str())
        .await?
        .refuse_merge_generated(&clauses)?;
    let sources = read_source(engine, admission, &source, source_rows.as_deref()).await?;
    let targets =
        document_ops::sets::read_documents(engine, target_collection.as_str(), target_system_time)
            .await?;
    let mutations = document_ops::sets::plan_merge_rows(
        engine,
        document_ops::sets::MergeRows {
            targets: &targets,
            sources: &sources,
            source_alias: &source_alias,
            target_join_col: &target_join_col,
            source_join_col: &source_join_col,
            clauses: &clauses,
        },
    )?;
    unit::execute_admitted(
        engine,
        admission,
        target_collection.as_str(),
        mutations,
        DocumentWriteOptions {
            sql_returning: None,
            returning: returning.as_ref(),
            read_filters: &rls_filters,
            write_check: &rls_write_check,
            command: "MERGE",
        },
    )
    .await
}
