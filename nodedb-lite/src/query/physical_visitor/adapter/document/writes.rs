// SPDX-License-Identifier: Apache-2.0
//! DocumentOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::{DocumentOp, UpsertValidTime};

use crate::error::LiteError;
use crate::query::document_ops::row_valid_time::{insert_change, row_entry};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use crate::query::document_ops::unit::{self, DocumentMutation, DocumentWriteOptions};
use crate::query::document_ops::writes::{
    PredicateMutation, PredicateWrite, execute_predicate_coordinated,
};
use crate::query::physical_visitor::adapter::LitePhysicalFut;

use super::row_source::read_source;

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
            valid_time,
            ..
        } => {
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Put {
                    id: document_id.into(),
                    body: value,
                    valid_time,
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
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Insert {
                    id: document_id.into(),
                    body: value,
                    if_absent,
                    valid_time: insert_change(valid_time),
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
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Update {
                    id: document_id.into(),
                    updates,
                    valid_time,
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
            unit::execute_coordinated(
                engine,
                permit,
                collection.as_str(),
                vec![DocumentMutation::Upsert {
                    id: document_id.into(),
                    body: value,
                    on_conflict_updates,
                    valid_time: UpsertValidTime {
                        row: valid_time,
                        on_conflict: on_conflict_valid_time,
                    },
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
            let rows = documents.len();
            let mutations = documents
                .into_iter()
                .enumerate()
                .map(|(index, (id, body))| {
                    let bounds = row_entry(collection.as_str(), &valid_times, rows, index)?;
                    Ok(DocumentMutation::Insert {
                        id: id.into(),
                        body,
                        if_absent,
                        valid_time: insert_change(bounds),
                    })
                })
                .collect::<Result<Vec<_>, LiteError>>()?;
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
            let rows = documents.len();
            let mutations = documents
                .into_iter()
                .enumerate()
                .map(|(index, (id, body))| {
                    let row = row_entry(collection.as_str(), &valid_times, rows, index)?;
                    Ok(DocumentMutation::Upsert {
                        id: id.into(),
                        body,
                        on_conflict_updates: on_conflict_updates.clone(),
                        valid_time: UpsertValidTime {
                            row,
                            on_conflict: on_conflict_valid_time,
                        },
                    })
                })
                .collect::<Result<Vec<_>, LiteError>>()?;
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
            execute_predicate_coordinated(
                engine,
                permit,
                PredicateWrite {
                    collection: collection.as_str(),
                    filters: &filters,
                    scope: system_time,
                    mutation: PredicateMutation::Update(&updates, valid_time),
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
            crate::query::txn::truncate::stage::truncate(
                engine,
                permit,
                crate::query::txn::truncate::stage::TruncateTarget {
                    collection: collection.as_str(),
                    engine: nodedb_sql::types::query::EngineType::DocumentSchemaless,
                    #[cfg(feature = "columnar")]
                    mode: crate::engine::columnar::TruncateMode::Now,
                    restart_identity,
                },
            )
            .await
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
                            valid_time: Default::default(),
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
        DocumentOp::UpdateFromJoin { .. } => {
            super::join_writes::update_from_join(engine, admission, op).await
        }
        DocumentOp::Merge { .. } => super::join_writes::merge(engine, admission, op).await,
        // The document dispatcher routes reads, index maintenance and the
        // governed-write wire shapes elsewhere. Each one is named, so a new
        // variant needs a routing decision here.
        DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::Register { .. }
        | DocumentOp::RegisterBatch(_)
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::DropIndex { .. }
        | DocumentOp::BackfillIndex { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::ApplyBalanceDelta { .. }
        | DocumentOp::ResolveWrite(_)
        | DocumentOp::ResolvedWrite { .. } => Err(LiteError::BadRequest {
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
            valid_times: vec![nodedb_physical::physical_plan::ValidTimeBounds::ALL_TIME; 2],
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
