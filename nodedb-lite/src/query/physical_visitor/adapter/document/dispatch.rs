// SPDX-License-Identifier: Apache-2.0
//! DocumentOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{RlsWriteCheck, SystemTimeScope};

use crate::error::LiteError;
use crate::query::document_ops;
use crate::query::document_ops::history_reads;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use crate::query::physical_visitor::adapter::LitePhysicalFut;
use crate::query::physical_visitor::adapter::document_index;
use crate::query::physical_visitor::adapter::policy::deny_policy;

pub(in crate::query::physical_visitor::adapter) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &DocumentOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        DocumentOp::PointGet {
            collection,
            document_id,
            surrogate: _,
            pk_bytes: _,
            rls_filters,
            system_time,
            valid_at_ms,
            include_version: _,
        } => {
            // PointGet carries no write-check slot: it never writes.
            deny_policy(
                "DocumentOp::PointGet",
                None,
                &[rls_filters.as_slice()],
                &RlsWriteCheck::NoPolicyApplies,
            )?;
            let col = collection.clone();
            let doc_id = document_id.clone();
            let scope = *system_time;
            let valid_at_ms = *valid_at_ms;
            Ok(Box::pin(async move {
                history_reads::point_get_at(engine, col.as_str(), &doc_id, scope, valid_at_ms).await
            }))
        }

        DocumentOp::Scan {
            collection,
            limit,
            offset,
            sort_keys,
            filters,
            rls_filters,
            distinct,
            projection,
            computed_columns,
            window_functions,
            system_time,
            valid_at_ms,
            prefilter,
        } => {
            // Lite's document scan filters, offsets and limits. Every other
            // stage changes the result, so a plan that carries one is refused.
            let unsupported = [
                (!sort_keys.is_empty(), "sort keys"),
                (*distinct, "DISTINCT"),
                (!projection.is_empty(), "a projection"),
                (!computed_columns.is_empty(), "computed columns"),
                (!window_functions.is_empty(), "window functions"),
                (prefilter.is_some(), "a surrogate prefilter"),
            ];
            if let Some((_, what)) = unsupported.iter().find(|(present, _)| *present) {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "DocumentOp::Scan of '{}' with {what} is not supported in Lite",
                        collection.as_str()
                    ),
                });
            }
            let col = collection.clone();
            let filters = filters.clone();
            let rls_filters = rls_filters.clone();
            let scope = *system_time;
            let valid_at_ms = *valid_at_ms;
            let limit = *limit;
            let offset = *offset;
            Ok(Box::pin(async move {
                history_reads::scan_at(
                    engine,
                    col.as_str(),
                    history_reads::ScanRead {
                        scope,
                        valid_at_ms,
                        filters: &filters,
                        rls_filters: &rls_filters,
                        limit,
                        offset,
                    },
                )
                .await
            }))
        }

        DocumentOp::RangeScan {
            collection,
            field,
            lower,
            upper,
            limit,
            rls_filters,
            with_valid_time,
            ..
        } => {
            if *with_valid_time {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "DocumentOp::RangeScan of '{}' with stored valid intervals is not \
                         supported in Lite",
                        collection.as_str()
                    ),
                });
            }
            // RangeScan carries no write-check slot: it never writes.
            deny_policy(
                "DocumentOp::RangeScan",
                None,
                &[rls_filters.as_slice()],
                &RlsWriteCheck::NoPolicyApplies,
            )?;
            let col = collection.clone();
            let field = field.clone();
            let lower = lower.clone();
            let upper = upper.clone();
            let limit = *limit;
            Ok(Box::pin(async move {
                document_ops::reads::range_scan(
                    engine,
                    col.as_str(),
                    &field,
                    lower.as_deref(),
                    upper.as_deref(),
                    limit,
                )
                .await
            }))
        }

        DocumentOp::IndexedFetch {
            collection,
            path,
            value,
            limit,
            offset,
            system_time,
            ..
        } => {
            current_only("DocumentOp::IndexedFetch", collection.as_str(), system_time)?;
            document_index::indexed_fetch(engine, collection.as_str(), path, value, *limit, *offset)
        }

        DocumentOp::IndexLookup {
            collection,
            path,
            value,
            system_time,
        } => {
            current_only("DocumentOp::IndexLookup", collection.as_str(), system_time)?;
            document_index::index_lookup(engine, collection.as_str(), path, value)
        }

        DocumentOp::EstimateCount { collection, .. } => {
            let col = collection.clone();
            Ok(Box::pin(async move {
                document_ops::reads::estimate_count(engine, col.as_str()).await
            }))
        }

        DocumentOp::PointPut { .. }
        | DocumentOp::PointInsert { .. }
        | DocumentOp::PointUpdate { .. }
        | DocumentOp::PointDelete { .. }
        | DocumentOp::BatchInsert { .. }
        | DocumentOp::BatchUpsert { .. }
        | DocumentOp::Upsert { .. }
        | DocumentOp::Truncate { .. }
        | DocumentOp::BulkUpdate { .. }
        | DocumentOp::BulkDelete { .. }
        | DocumentOp::InsertSelect { .. }
        | DocumentOp::UpdateFromJoin { .. }
        | DocumentOp::Merge { .. } => super::writes::dispatch(engine, permit, op),
        DocumentOp::Register {
            collection,
            storage_mode,
            ..
        } => {
            let col = collection.clone();
            let mode = storage_mode.clone();
            Ok(Box::pin(async move {
                document_ops::indexes::register(engine, col.as_str(), &mode).await
            }))
        }

        DocumentOp::RegisterBatch(specs) => {
            let entries: Vec<_> = specs
                .iter()
                .map(|spec| (spec.collection.clone(), spec.storage_mode.clone()))
                .collect();
            Ok(Box::pin(async move {
                let mut result = nodedb_types::result::QueryResult::empty();
                for (col, mode) in &entries {
                    result = document_ops::indexes::register(engine, col.as_str(), mode).await?;
                }
                Ok(result)
            }))
        }

        DocumentOp::DropIndex {
            collection,
            field,
            owner: _,
            fence: _,
        } => document_index::drop_index(engine, collection.as_str(), field),

        DocumentOp::BackfillIndex {
            collection,
            path,
            is_array,
            unique,
            case_insensitive,
            predicate,
            owner: _,
            fence: _,
        } => document_index::backfill_index(
            engine,
            collection.as_str(),
            document_index::BackfillFlags {
                path,
                is_array: *is_array,
                unique: *unique,
                case_insensitive: *case_insensitive,
                predicate: predicate.as_deref(),
            },
        ),

        DocumentOp::MaterializeScan {
            collection,
            cursor,
            count,
            system_time,
            ..
        } => {
            current_only(
                "DocumentOp::MaterializeScan",
                collection.as_str(),
                system_time,
            )?;
            let col = collection.clone();
            let cursor = cursor.clone();
            let count = *count;
            Ok(Box::pin(async move {
                document_ops::sets::materialize_scan(engine, col.as_str(), &cursor, count).await
            }))
        }

        // A materialized-sum binding splits its write across the source row and
        // the target balance, which Origin homes on separate vShards and commits
        // through Calvin. Lite has no binding maintenance, so a plan carrying
        // this op would apply the source write and silently lose the balance.
        DocumentOp::ApplyBalanceDelta {
            collection, column, ..
        } => Err(LiteError::Unsupported {
            detail: format!(
                "ApplyBalanceDelta on {collection}.{column}: materialized-sum \
                 bindings are maintained by the Origin data plane and are \
                 unsupported on the Lite engine"
            ),
        }),

        // ResolveWrite/ResolvedWrite split a governed write into a resolve
        // pass and a replay pass so every replica applies the same decision.
        // Lite has no replica set to keep in sync, so its SQL visitor and CRDT
        // sync execute Merge/UpdateFromJoin/PointUpdate/etc. directly and
        // never wrap them in this pair.
        DocumentOp::ResolveWrite(_) => Err(LiteError::Unsupported {
            detail: "DocumentOp::ResolveWrite is the resolve pass of a governed \
                     write Origin replays across replicas; Lite's single-node \
                     engine executes writes directly and never emits it"
                .into(),
        }),

        DocumentOp::ResolvedWrite { .. } => Err(LiteError::Unsupported {
            detail: "DocumentOp::ResolvedWrite replays a decision made by \
                     Origin's Raft leader, which has no equivalent on the \
                     single-node Lite engine"
                .into(),
        }),
    }
}

/// Refuse a read of `op` at any scope but `Current`.
///
/// The document index and the materialize scan hold current entries only.
/// Lite keeps no versioned index and no clone copy cut.
fn current_only(op: &str, collection: &str, scope: &SystemTimeScope) -> Result<(), LiteError> {
    if scope.is_current() {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "{op} of '{collection}' at {scope:?}: Lite reads this op at the current \
             state only"
        ),
    })
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use nodedb_physical::physical_plan::{DocumentOp, SortKeySpec};
    use nodedb_types::value::Value;
    use nodedb_types::{DatabaseId, NANOS_PER_MS, QualifiedCollection, SystemTimeScope};

    use super::dispatch;
    use crate::engine::document::history::ops::{set_bitemporal, versioned_put};
    use crate::error::LiteError;
    use crate::query::engine::test_engine;

    fn scan_at(system_time: SystemTimeScope, sort_keys: Vec<SortKeySpec>) -> DocumentOp {
        DocumentOp::Scan {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            limit: usize::MAX,
            offset: 0,
            sort_keys,
            filters: Vec::new(),
            rls_filters: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time,
            valid_at_ms: None,
            prefilter: None,
        }
    }

    #[tokio::test]
    async fn a_document_scan_as_of_reads_the_history() {
        let engine = test_engine().await;
        let storage = &*engine.storage;
        set_bitemporal(storage, "docs", true).await.expect("flag");
        let body = nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(HashMap::from([(
            "n".to_string(),
            Value::Integer(1),
        )])))
        .expect("body");
        versioned_put(storage, "docs", "d1", &body, 100 * NANOS_PER_MS, None, None)
            .await
            .expect("put");
        let op = scan_at(SystemTimeScope::AsOf(150), Vec::new());
        let at_cut = dispatch(&engine, None, &op)
            .expect("dispatches")
            .await
            .expect("scan");
        assert_eq!(at_cut.rows.len(), 1);
        assert_eq!(at_cut.rows[0][0], Value::String("d1".into()));
        let op = scan_at(SystemTimeScope::AsOf(50), Vec::new());
        let before = dispatch(&engine, None, &op)
            .expect("dispatches")
            .await
            .expect("scan");
        assert!(before.rows.is_empty());
    }

    #[tokio::test]
    async fn a_document_scan_with_an_unapplied_stage_is_refused() {
        let engine = test_engine().await;
        let op = scan_at(
            SystemTimeScope::Current,
            vec![SortKeySpec::column("n".to_string(), true)],
        );
        let err = dispatch(&engine, None, &op).err().expect("refused");
        assert!(matches!(err, LiteError::Unsupported { .. }), "{err}");
    }
}
