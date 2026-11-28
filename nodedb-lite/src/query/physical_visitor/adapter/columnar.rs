// SPDX-License-Identifier: Apache-2.0
//! ColumnarOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::ColumnarOp;
use nodedb_types::SystemTimeScope;

use crate::engine::columnar::TruncateMode;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::query::columnar_ops;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::LitePhysicalFut;
use super::policy::deny_policy;

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &ColumnarOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    // A physical columnar row write commits its own candidate. Under the
    // admission of an open transaction block it would commit outside it.
    if let Some(admitted) = permit
        && engine.txn_blocks.block_for(admitted).is_some()
        && matches!(
            op,
            ColumnarOp::Insert { .. } | ColumnarOp::Update { .. } | ColumnarOp::Delete { .. }
        )
    {
        return Err(crate::error::TxnError::NotInTransactionBlock {
            statement: "a physical columnar row write".into(),
        }
        .into());
    }
    dispatch_admitted(engine, permit, op)
}

/// Run the write `op` under fresh write admission.
fn admitted<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    op: &ColumnarOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let op = op.clone();
    Ok(Box::pin(async move {
        let guard = engine.fts_state.admit_mutation().await?;
        let result = match dispatch_admitted(engine, Some(guard.permit()), &op) {
            Ok(future) => future.await,
            Err(error) => Err(error),
        };
        guard.finish(result)
    }))
}

/// Dispatch `op` under `permit`. A write with no permit takes write
/// admission first, so every write draws its ordinals under admission.
pub(super) fn dispatch_admitted<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &ColumnarOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        ColumnarOp::Scan {
            collection,
            projection,
            limit,
            filters,
            sort_keys,
            system_time,
            valid_at_ms,
            prefilter,
            computed_columns,
            ..
        } => {
            let cut = columnar_ops::reads::scan_cut(engine, collection.as_str(), *system_time)?;
            let col = collection.clone();
            let proj = projection.clone();
            let lim = *limit;
            let filt = filters.clone();
            let sort = sort_keys.clone();
            let valid_at = *valid_at_ms;
            let pf = prefilter.clone();
            let cc = computed_columns.clone();
            Ok(Box::pin(async move {
                columnar_ops::reads::scan(
                    engine,
                    col.as_str(),
                    columnar_ops::reads::ScanParams {
                        projection: proj,
                        limit: lim,
                        filters_bytes: filt,
                        sort_keys: sort,
                        cut,
                        valid_at_ms: valid_at,
                        prefilter: pf,
                        computed_columns: cc,
                    },
                )
                .await
            }))
        }

        ColumnarOp::Insert {
            collection,
            payload,
            format,
            intent,
            on_conflict_updates,
            surrogates,
            schema_bytes,
            wal_lsn: _,
            provenance: _,
            system_from,
            restored_versions,
            rls_write_check,
            returning,
            rls_filters,
        } => {
            let Some(permit) = permit else {
                return admitted(engine, op);
            };
            deny_policy(
                "ColumnarOp::Insert",
                returning.as_ref(),
                &[rls_filters.as_slice()],
                rls_write_check,
            )?;
            let col = collection.clone();
            let pay = payload.clone();
            let fmt = format.clone();
            let int = *intent;
            let ocu = on_conflict_updates.clone();
            let surr = surrogates.clone();
            let sb = schema_bytes.clone();
            let first_stamp = *system_from;
            let restored = restored_versions.clone();
            Ok(Box::pin(async move {
                let (result, _inserted_rows) = columnar_ops::writes::insert(
                    engine,
                    Some(permit),
                    col.as_str(),
                    columnar_ops::writes::InsertParams {
                        payload: &pay,
                        format: &fmt,
                        intent: int,
                        on_conflict_updates: &ocu,
                        surrogates: &surr,
                        schema_bytes: &sb,
                        system_from: SystemStamp::or_fresh(first_stamp, permit.ordinal_admission()),
                        restored_versions: &restored,
                    },
                )
                .await?;
                Ok(result)
            }))
        }

        ColumnarOp::Update {
            collection,
            filters,
            updates,
            system_from,
            rls_write_check,
            system_time,
        } => {
            let Some(permit) = permit else {
                return admitted(engine, op);
            };
            deny_policy("ColumnarOp::Update", None, &[], rls_write_check)?;
            dml_match_current("ColumnarOp::Update", collection.as_str(), system_time)?;
            let col = collection.clone();
            let filt = filters.clone();
            let upd = updates.clone();
            let stamp = *system_from;
            Ok(Box::pin(async move {
                let stamp = SystemStamp::or_fresh(stamp, permit.ordinal_admission());
                columnar_ops::writes::update(engine, Some(permit), col.as_str(), &filt, &upd, stamp)
                    .await
            }))
        }

        ColumnarOp::Delete {
            collection,
            filters,
            system_from,
            rls_write_check,
            system_time,
        } => {
            let Some(permit) = permit else {
                return admitted(engine, op);
            };
            deny_policy("ColumnarOp::Delete", None, &[], rls_write_check)?;
            dml_match_current("ColumnarOp::Delete", collection.as_str(), system_time)?;
            let col = collection.clone();
            let filt = filters.clone();
            let stamp = *system_from;
            Ok(Box::pin(async move {
                let stamp = SystemStamp::or_fresh(stamp, permit.ordinal_admission());
                columnar_ops::writes::delete(engine, permit, col.as_str(), &filt, stamp).await
            }))
        }

        ColumnarOp::Truncate {
            collection,
            restart_identity,
            system_from,
            erase_history,
        } => {
            let Some(permit) = permit else {
                return admitted(engine, op);
            };
            let col = collection.clone();
            let restart = *restart_identity;
            let mode = match (*erase_history, *system_from) {
                (true, _) => TruncateMode::EraseHistory,
                (false, Some(stamp)) => TruncateMode::At(stamp),
                (false, None) => TruncateMode::Now,
            };
            Ok(Box::pin(async move {
                crate::query::txn::truncate::stage::truncate(
                    engine,
                    Some(permit),
                    crate::query::txn::truncate::stage::TruncateTarget {
                        collection: col.as_str(),
                        engine: nodedb_sql::types::query::EngineType::Columnar,
                        mode,
                        restart_identity: restart,
                    },
                )
                .await
            }))
        }

        ColumnarOp::MaterializeScan {
            collection,
            cursor,
            count,
            system_as_of_ms,
        } => {
            let scope = system_as_of_ms.map_or(SystemTimeScope::Current, SystemTimeScope::AsOf);
            let cut = columnar_ops::reads::scan_cut(engine, collection.as_str(), scope)?;
            let col = collection.clone();
            let cur = cursor.clone();
            let cnt = *count;
            Ok(Box::pin(async move {
                columnar_ops::reads::materialize_scan(engine, col.as_str(), &cur, cnt, cut).await
            }))
        }

        // ResolvedUpdate/ResolvedDelete/ResolveDml are the resolve-before-propose
        // wire shape Origin uses so a follower applies exactly the rows a Raft
        // leader already decided against a live write identity. Lite is
        // single-node with no Raft replay, so its SQL visitor and CRDT sync
        // resolve predicate UPDATE/DELETE directly and never emit these.
        ColumnarOp::ResolvedUpdate { collection, .. } => Err(LiteError::Unsupported {
            detail: format!(
                "ColumnarOp::ResolvedUpdate on {collection}: replays a decision \
                 made by Origin's Raft leader, which has no equivalent on the \
                 single-node Lite engine"
            ),
        }),

        ColumnarOp::ResolvedDelete { collection, .. } => Err(LiteError::Unsupported {
            detail: format!(
                "ColumnarOp::ResolvedDelete on {collection}: replays a decision \
                 made by Origin's Raft leader, which has no equivalent on the \
                 single-node Lite engine"
            ),
        }),

        ColumnarOp::ResolveDml { collection, .. } => Err(LiteError::Unsupported {
            detail: format!(
                "ColumnarOp::ResolveDml on {collection}: is the resolve pass of \
                 Origin's cross-vshard write path, which Lite's single-node \
                 engine never emits or needs to interpret"
            ),
        }),
    }
}

/// An UPDATE or DELETE matches the newest version of each key. Lite runs no
/// transaction block, so a `TxnSnapshot` match, or any other scope, answers
/// `Unsupported`.
fn dml_match_current(op: &str, collection: &str, scope: &SystemTimeScope) -> Result<(), LiteError> {
    if scope.is_current() {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "{op} on {collection}: matching rows at {scope:?} needs a transaction \
             snapshot, which Lite does not keep; Lite matches the current rows"
        ),
    })
}
