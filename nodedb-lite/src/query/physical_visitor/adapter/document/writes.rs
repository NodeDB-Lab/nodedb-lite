// SPDX-License-Identifier: Apache-2.0
//! DocumentOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::{DocumentOp, ValidTimeBounds};

use crate::error::LiteError;
use crate::query::document_ops;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::document_ops::writes::{
    PredicateMutation, PredicateWrite, execute_predicate_coordinated,
};
use crate::query::physical_visitor::adapter::LitePhysicalFut;

use super::row_source::read_source;
use super::valid_time_refusal::refuse_valid_time;

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &DocumentOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let op = op.clone();
    Ok(Box::pin(async move {
        if let Some(permit) = permit {
            return execute(engine, permit, op).await;
        }
        let guard = engine.fts_state.admit_mutation().await?;
        let result = execute(engine, guard.permit(), op).await;
        guard.finish(result)
    }))
}

async fn execute<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: &crate::engine::fts::coordinator::TextMutationPermit,
    op: DocumentOp,
) -> Result<nodedb_types::result::QueryResult, LiteError> {
    let permit = Some(admission);
    match op {
        DocumentOp::PointPut {
            collection,
            document_id,
            value,
            returning,
            rls_filters,
            rls_write_check,
            ..
        } => {
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Put {
                    id: document_id.into(),
                    body: value,
                }],
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &rls_write_check,
                    command: "INSERT",
                },
            )
            .await
        }
        DocumentOp::PointInsert {
            collection,
            document_id,
            value,
            if_absent,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
            ..
        } => {
            refuse_valid_time(
                "DocumentOp::PointInsert",
                collection.as_str(),
                valid_time != ValidTimeBounds::ALL_TIME,
            )?;
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Insert {
                    id: document_id.into(),
                    body: value,
                    if_absent,
                }],
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &rls_write_check,
                    command: "INSERT",
                },
            )
            .await
        }
        DocumentOp::PointUpdate {
            collection,
            document_id,
            updates,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
            ..
        } => {
            refuse_valid_time(
                "DocumentOp::PointUpdate",
                collection.as_str(),
                !valid_time.is_unchanged(),
            )?;
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Update {
                    id: document_id.into(),
                    updates,
                }],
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
        DocumentOp::PointDelete {
            collection,
            document_id,
            returning,
            rls_filters,
            rls_write_check,
            ..
        } => {
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Delete {
                    id: document_id.into(),
                }],
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &rls_write_check,
                    command: "DELETE",
                },
            )
            .await
        }
        DocumentOp::Upsert {
            collection,
            document_id,
            value,
            on_conflict_updates,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
            on_conflict_valid_time,
            ..
        } => {
            refuse_valid_time(
                "DocumentOp::Upsert",
                collection.as_str(),
                valid_time.is_some() || !on_conflict_valid_time.is_unchanged(),
            )?;
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Upsert {
                    id: document_id.into(),
                    body: value,
                    on_conflict_updates,
                }],
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &rls_write_check,
                    command: "UPSERT",
                },
            )
            .await
        }
        DocumentOp::BatchInsert {
            collection,
            documents,
            if_absent,
            returning,
            rls_filters,
            rls_write_check,
            valid_times,
            ..
        } => {
            refuse_valid_time(
                "DocumentOp::BatchInsert",
                collection.as_str(),
                valid_times
                    .iter()
                    .any(|bounds| *bounds != ValidTimeBounds::ALL_TIME),
            )?;
            let mutations = documents
                .into_iter()
                .map(|(id, body)| DocumentMutation::Insert {
                    id: id.into(),
                    body,
                    if_absent,
                })
                .collect();
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                mutations,
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &rls_write_check,
                    command: "INSERT",
                },
            )
            .await
        }
        DocumentOp::BatchUpsert {
            collection,
            documents,
            on_conflict_updates,
            returning,
            rls_filters,
            rls_write_check,
            valid_times,
            on_conflict_valid_time,
            ..
        } => {
            refuse_valid_time(
                "DocumentOp::BatchUpsert",
                collection.as_str(),
                valid_times.iter().any(Option::is_some) || !on_conflict_valid_time.is_unchanged(),
            )?;
            let mutations = documents
                .into_iter()
                .map(|(id, body)| DocumentMutation::Upsert {
                    id: id.into(),
                    body,
                    on_conflict_updates: on_conflict_updates.clone(),
                })
                .collect();
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                mutations,
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &rls_write_check,
                    command: "UPSERT",
                },
            )
            .await
        }
        DocumentOp::BulkUpdate {
            collection,
            filters,
            updates,
            system_time,
            returning,
            rls_filters,
            rls_write_check,
            valid_time,
            ..
        } => {
            refuse_valid_time(
                "DocumentOp::BulkUpdate",
                collection.as_str(),
                !valid_time.is_unchanged(),
            )?;
            execute_predicate_coordinated(
                engine,
                permit,
                PredicateWrite {
                    collection: collection.as_str(),
                    filters: &filters,
                    scope: system_time,
                    mutation: PredicateMutation::Update(&updates),
                    options: DocumentWriteOptions {
                        sql_returning: None,
                        returning: returning.as_ref(),
                        read_filters: &rls_filters,
                        write_check: &rls_write_check,
                        command: "UPDATE",
                    },
                },
            )
            .await
        }
        DocumentOp::BulkDelete {
            collection,
            filters,
            system_time,
            returning,
            rls_filters,
            rls_write_check,
            ..
        } => {
            execute_predicate_coordinated(
                engine,
                permit,
                PredicateWrite {
                    collection: collection.as_str(),
                    filters: &filters,
                    scope: system_time,
                    mutation: PredicateMutation::Delete,
                    options: DocumentWriteOptions {
                        sql_returning: None,
                        returning: returning.as_ref(),
                        read_filters: &rls_filters,
                        write_check: &rls_write_check,
                        command: "DELETE",
                    },
                },
            )
            .await
        }
        DocumentOp::Truncate {
            collection,
            restart_identity,
            ..
        } => {
            let result =
                document_ops::writes::truncate_coordinated(engine, permit, collection.as_str())
                    .await?;
            crate::query::truncate::restart_identity(engine, collection.as_str(), restart_identity);
            Ok(result)
        }
        DocumentOp::InsertSelect {
            target_collection,
            source,
            returning,
            rls_filters,
        } => {
            let rows = read_source(engine, admission, &source, None).await?;
            let mutations =
                rows.into_iter()
                    .map(|row| {
                        let id = crate::query::document_ops::unit::DocumentTarget::Row;
                        let body = zerompk::to_msgpack_vec(&nodedb_types::Value::Object(row))
                            .map_err(|error| LiteError::Serialization {
                                detail: format!("encode copied document: {error}"),
                            })?;
                        Ok(DocumentMutation::Insert {
                            id,
                            body,
                            if_absent: false,
                        })
                    })
                    .collect::<Result<Vec<_>, LiteError>>()?;
            unit::execute_admitted(
                engine,
                admission,
                target_collection.as_str(),
                mutations,
                DocumentWriteOptions {
                    sql_returning: None,
                    returning: returning.as_ref(),
                    read_filters: &rls_filters,
                    write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                    command: "INSERT",
                },
            )
            .await
        }
        DocumentOp::UpdateFromJoin {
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
        } => {
            let sources = read_source(engine, admission, &source, source_rows.as_deref()).await?;
            let targets = document_ops::sets::read_documents(
                engine,
                target_collection.as_str(),
                target_system_time,
            )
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
        DocumentOp::Merge {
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
        } => {
            let sources = read_source(engine, admission, &source, source_rows.as_deref()).await?;
            let targets = document_ops::sets::read_documents(
                engine,
                target_collection.as_str(),
                target_system_time,
            )
            .await?;
            let mutations = document_ops::sets::plan_merge_rows(
                engine,
                document_ops::sets::MergeRows {
                    target_collection: target_collection.as_str(),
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
        _ => Err(LiteError::BadRequest {
            detail: "document write dispatch received a non-write operation".into(),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_query::scan_filter::{FilterOp, ScanFilter};
    use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, Value};
    use std::collections::HashMap;

    fn batch(check: RlsWriteCheck) -> DocumentOp {
        let documents = [("a", "alice"), ("b", "bob")]
            .into_iter()
            .map(|(id, owner)| {
                (
                    id.into(),
                    zerompk::to_msgpack_vec(&Value::Object(HashMap::from([(
                        "owner".into(),
                        Value::String(owner.into()),
                    )])))
                    .expect("body"),
                )
            })
            .collect();
        DocumentOp::BatchInsert {
            collection: QualifiedCollection::from_stored(DatabaseId::DEFAULT, "docs".into())
                .expect("collection"),
            documents,
            if_absent: false,
            surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: check,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_times: vec![ValidTimeBounds::ALL_TIME; 2],
        }
    }

    #[tokio::test]
    async fn physical_batch_policy_denies_before_any_row_or_delta_lands() {
        let engine = crate::query::engine::test_engine().await;
        let predicate = zerompk::to_msgpack_vec(&vec![ScanFilter {
            field: "owner".into(),
            op: FilterOp::Eq,
            value: Value::String("alice".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("predicate");
        let op = batch(RlsWriteCheck::Predicate(predicate));
        let result = dispatch(&engine, None, &op).expect("dispatch").await;
        assert!(matches!(result, Err(LiteError::AuthorizationDenied { .. })));
        let crdt = engine.crdt.lock().expect("crdt");
        assert!(!crdt.exists("docs", "a"));
        assert!(!crdt.exists("docs", "b"));
        assert!(crdt.pending_deltas().is_empty());
    }

    #[tokio::test]
    async fn untrusted_pending_batch_policy_stays_closed() {
        let engine = crate::query::engine::test_engine().await;
        let op = batch(RlsWriteCheck::PendingInjection);
        let result = dispatch(&engine, None, &op).expect("dispatch").await;
        assert!(matches!(result, Err(LiteError::AuthorizationDenied { .. })));
        assert!(
            engine
                .crdt
                .lock()
                .expect("crdt")
                .list_ids("docs")
                .is_empty()
        );
    }
}
