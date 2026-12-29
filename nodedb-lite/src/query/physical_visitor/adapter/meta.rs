// SPDX-License-Identifier: Apache-2.0
//! MetaOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::MetaOp;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::meta_ops;
use crate::query::meta_ops::temporal::{enforce_retention_admitted, purge_columnar_admitted};
use crate::query::timeseries_ops::scope as timeseries_scope;
use crate::storage::engine::StorageEngine;

use super::LitePhysicalFut;
use super::meta_unsupported as unsupported;

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &MetaOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        MetaOp::CreateSnapshot => Ok(Box::pin(async move {
            meta_ops::handle_create_snapshot(engine).await
        })),
        MetaOp::Compact => Ok(Box::pin(
            async move { meta_ops::handle_compact(engine).await },
        )),
        MetaOp::Checkpoint => Ok(Box::pin(async move {
            meta_ops::handle_checkpoint(engine).await
        })),
        MetaOp::UnregisterCollection {
            tenant_id,
            name,
            purge_lsn,
            // Lite is single-process/single-core: it always owns and reclaims
            // its own on-disk L1 files, so the Control-Plane fan-out flag
            // (which selects exactly one core to unlink the shared files) does
            // not apply here — this core always fully reclaims.
            reclaim_l1_files: _,
        } => {
            let tid = *tenant_id;
            let n = name.clone();
            let lsn = *purge_lsn;
            Ok(Box::pin(async move {
                meta_ops::lifecycle::handle_unregister_collection_coordinated(
                    engine, permit, tid, &n, lsn,
                )
                .await
            }))
        }
        MetaOp::UnregisterMaterializedView { tenant_id, name } => {
            let tid = *tenant_id;
            let n = name.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_unregister_materialized_view(engine, tid, &n).await
            }))
        }
        // Lite's convert probes its own per-engine stores (CRDT, strict) and
        // decodes each with that store's schema, so the plan-level storage
        // modes carry nothing Lite acts on. Lite runs a convert once, from its
        // DDL, and never replays one from a log, so the generation and the
        // incarnation, which guard a log replay, carry nothing either.
        MetaOp::ConvertCollection {
            collection,
            target_type,
            schema_json,
            source_storage_mode: _,
            target_storage_mode: _,
            generation: _,
            incarnation: _,
        } => {
            let col = collection.clone();
            let tt = target_type.clone();
            let sj = schema_json.clone();
            Ok(Box::pin(async move {
                meta_ops::lifecycle::handle_convert_collection_coordinated(
                    engine,
                    permit,
                    col.as_str(),
                    &tt,
                    &sj,
                )
                .await
            }))
        }
        MetaOp::RegisterContinuousAggregate { def } => {
            let d = def.clone();
            Ok(Box::pin(async move {
                meta_ops::continuous_agg::register_aggregate_admitted(engine, permit, d).await
            }))
        }
        MetaOp::UnregisterContinuousAggregate { name } => {
            let n = name.clone();
            Ok(Box::pin(async move {
                meta_ops::continuous_agg::unregister_aggregate_admitted(engine, permit, &n).await
            }))
        }
        MetaOp::ListContinuousAggregates => Ok(Box::pin(async move {
            meta_ops::handle_list_continuous_aggregates(engine).await
        })),
        MetaOp::ContinuousAggregatesRegistered => Ok(Box::pin(async move {
            meta_ops::handle_continuous_aggregates_registered().await
        })),
        // Lite folds each flush into its aggregates as the flush runs and
        // never applies a refresh cut, so no cut exists to wait for.
        MetaOp::AwaitContinuousAggregateRefresh {
            collection,
            name,
            refresh_id,
        } => Err(LiteError::Unsupported {
            detail: format!(
                "MetaOp::AwaitContinuousAggregateRefresh of '{name}' on '{collection}' \
                 (refresh {refresh_id}): refresh cuts are not supported in Lite"
            ),
        }),
        MetaOp::ApplyContinuousAggRetention { decided_ms } => {
            let decided = *decided_ms;
            Ok(Box::pin(async move {
                meta_ops::continuous_agg::retain_aggregates_admitted(engine, permit, decided).await
            }))
        }
        // Lite keeps materialized buckets in memory and folds each flush as
        // it runs. The image is the encoding of Origin's aggregate state for
        // a mirror's bootstrap, which Lite neither holds nor decodes.
        MetaOp::InstallAggregateImage { root, .. } => Err(LiteError::Unsupported {
            detail: format!(
                "MetaOp::InstallAggregateImage of '{root}' installs Origin's aggregate state \
                 for a mirror bootstrap; unsupported on the single-node Lite engine"
            ),
        }),
        MetaOp::QueryAggregateWatermark { aggregate_name } => {
            let n = aggregate_name.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_query_aggregate_watermark(engine, &n).await
            }))
        }
        MetaOp::QueryLastValues {
            collection,
            system_time,
        } => {
            timeseries_scope::require_current(
                "MetaOp::QueryLastValues",
                collection.as_str(),
                *system_time,
            )?;
            let col = collection.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_query_aggregate_last_values(engine, col.as_str()).await
            }))
        }
        MetaOp::QueryLastValue {
            collection,
            series_id,
            system_time,
        } => {
            timeseries_scope::require_current(
                "MetaOp::QueryLastValue",
                collection.as_str(),
                *system_time,
            )?;
            let col = collection.clone();
            let sid = *series_id;
            Ok(Box::pin(async move {
                meta_ops::handle_query_aggregate_last_value(engine, col.as_str(), sid).await
            }))
        }
        MetaOp::TemporalPurgeEdgeStore {
            tenant_id,
            collection,
            cutoff_system_ms,
        } => {
            let tid = *tenant_id;
            let col = collection.clone();
            let cut = *cutoff_system_ms;
            Ok(Box::pin(async move {
                meta_ops::handle_temporal_purge_edge_store(engine, tid, col.as_str(), cut).await
            }))
        }
        MetaOp::TemporalPurgeDocumentStrict {
            tenant_id,
            collection,
            cutoff_system_ms,
        } => {
            let tid = *tenant_id;
            let col = collection.clone();
            let cut = *cutoff_system_ms;
            Ok(Box::pin(async move {
                meta_ops::handle_temporal_purge_document_strict(engine, tid, col.as_str(), cut)
                    .await
            }))
        }
        // Origin reads `decided_ms` only to turn the cutoff into a timeseries
        // retention age, `decided_ms - cutoff_system_ms`, and back. Lite purges
        // at the cutoff directly, so the cut is the same.
        MetaOp::TemporalPurgeColumnar {
            tenant_id,
            collection,
            cutoff_system_ms,
            decided_ms: _,
            aggregates,
        } => {
            let tid = *tenant_id;
            let col = collection.clone();
            let cut = *cutoff_system_ms;
            let aggs = aggregates.clone();
            Ok(Box::pin(async move {
                meta_ops::require_registered_aggregates(engine, "TemporalPurgeColumnar", &aggs)?;
                purge_columnar_admitted(engine, permit, tid, col.as_str(), cut).await
            }))
        }
        MetaOp::TemporalPurgeCrdt {
            tenant_id,
            collection,
            cutoff_system_ms,
        } => {
            let tid = *tenant_id;
            let col = collection.clone();
            let cut = *cutoff_system_ms;
            Ok(Box::pin(async move {
                meta_ops::temporal::handle_temporal_purge_crdt_coordinated(
                    engine,
                    permit,
                    tid,
                    col.as_str(),
                    cut,
                )
                .await
            }))
        }
        MetaOp::TemporalPurgeArray {
            tenant_id,
            array_id,
            cutoff_system_ms,
        } => {
            let tid = *tenant_id;
            let aid = array_id.clone();
            let cut = *cutoff_system_ms;
            Ok(Box::pin(async move {
                meta_ops::handle_temporal_purge_array(engine, tid, &aid, cut).await
            }))
        }
        MetaOp::EnforceTimeseriesRetention {
            collection,
            max_age_ms,
            decided_ms,
            aggregates,
        } => {
            let col = collection.clone();
            let age = *max_age_ms;
            let decided = *decided_ms;
            let aggs = aggregates.clone();
            Ok(Box::pin(async move {
                meta_ops::require_registered_aggregates(
                    engine,
                    "EnforceTimeseriesRetention",
                    &aggs,
                )?;
                enforce_retention_admitted(engine, permit, col.as_str(), age, decided).await
            }))
        }
        MetaOp::AlterArray {
            array_id,
            audit_retain_ms,
            minimum_audit_retain_ms,
            schema_msgpack,
        } => {
            #[cfg(feature = "array")]
            {
                let aid = array_id.clone();
                let alter = crate::engine::array::alter::ArrayAlter {
                    audit_retain_ms: *audit_retain_ms,
                    minimum_audit_retain_ms: *minimum_audit_retain_ms,
                    schema: meta_ops::decode_altered_schema(&aid, schema_msgpack.as_deref())?,
                };
                Ok(Box::pin(async move {
                    meta_ops::handle_alter_array(engine, &aid, alter).await
                }))
            }
            #[cfg(not(feature = "array"))]
            {
                let _ = (
                    array_id,
                    audit_retain_ms,
                    minimum_audit_retain_ms,
                    schema_msgpack,
                );
                Err(LiteError::EngineNotCompiled {
                    engine: "array",
                    feature: "array",
                })
            }
        }
        MetaOp::PutSynonymGroup {
            tenant_id,
            record_json,
        } => {
            let tid = *tenant_id;
            let rj = record_json.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_put_synonym_group(engine, tid, &rj).await
            }))
        }
        MetaOp::DeleteSynonymGroup { tenant_id, name } => {
            let tid = *tenant_id;
            let n = name.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_delete_synonym_group(engine, tid, &n).await
            }))
        }
        // The set is whole. The install stores it, then every statement that
        // starts after it resolves against the set, as on an Origin core.
        MetaOp::SetCustomCrsSet { set } => {
            let set = set.clone();
            Ok(Box::pin(async move {
                engine.install_custom_crs_set(set).await?;
                Ok(QueryResult::empty())
            }))
        }
        MetaOp::RebuildIndex {
            collection,
            index_name,
            concurrent,
        } => {
            let col = collection.clone();
            let idx = index_name.clone();
            let conc = *concurrent;
            Ok(Box::pin(async move {
                meta_ops::handle_rebuild_index(engine, col.as_str(), idx.as_deref(), conc).await
            }))
        }
        MetaOp::QueryCollectionSize { tenant_id, name } => {
            let tid = *tenant_id;
            let n = name.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_query_collection_size(engine, tid, &n).await
            }))
        }
        // ── Distributed ops implemented on Lite ─────────────────────────────
        MetaOp::WalAppend { payload } => {
            let bytes = payload.clone();
            let storage = engine.storage.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_wal_append(&storage, &engine.wal_lsn, &bytes).await
            }))
        }
        MetaOp::Cancel { target_request_id } => {
            let rid = *target_request_id;
            let registry = engine.cancellation.clone();
            Ok(Box::pin(
                async move { meta_ops::handle_cancel(&registry, rid) },
            ))
        }
        MetaOp::TransactionBatch { plans, txn_id: _ } => {
            let plans = plans.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_txn_batch(engine, permit, &plans).await
            }))
        }
        MetaOp::CalvinExecuteStatic { plans, .. } => {
            let plans = plans.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_calvin_static(engine, &plans).await
            }))
        }
        MetaOp::CalvinExecutePassive { .. } => {
            Ok(Box::pin(
                async move { meta_ops::handle_calvin_passive().await },
            ))
        }
        MetaOp::CalvinExecuteActive { plans, .. } => {
            let plans = plans.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_calvin_active(engine, &plans).await
            }))
        }
        // ── Origin-only ops that Lite's plan converter never emits ───────────
        // A Lite write has its final outcome once it commits, so a
        // consistent cut needs no wait here.
        MetaOp::CreateTenantSnapshot {
            tenant_id,
            cut_watermark: _,
            cut_capture,
            arrays: _,
        } => {
            if cut_capture.is_some() {
                return Err(LiteError::Unsupported {
                    detail: "CreateTenantSnapshot with cut_capture is a cluster backup barrier \
                             capture; unsupported on single-node Lite"
                        .into(),
                });
            }
            let tid = *tenant_id;
            let storage = engine.storage.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_create_tenant_snapshot(&*storage, tid).await
            }))
        }
        MetaOp::RestoreTenantSnapshot {
            tenant_id,
            snapshot,
            ..
        } => {
            let tid = *tenant_id;
            let snap = snapshot.clone();
            let storage = engine.storage.clone();
            Ok(Box::pin(async move {
                meta_ops::handle_restore_tenant_snapshot(&*storage, tid, &snap).await
            }))
        }
        MetaOp::PurgeTenant { tenant_id, .. } => Err(unsupported::purge_tenant(*tenant_id)),
        MetaOp::ListTenantCollections { tenant_id } => {
            Err(unsupported::list_tenant_collections(*tenant_id))
        }
        MetaOp::PurgeDepartedVShards { .. } => Err(unsupported::purge_departed_vshards()),
        MetaOp::KvDueExpiries { .. } => Err(unsupported::kv_due_expiries()),
        MetaOp::RefreshGraphCount { .. } => Err(unsupported::refresh_graph_count()),
        MetaOp::QueryStorageBytes { .. } => Err(unsupported::query_storage_bytes()),
        MetaOp::StageWrite { .. }
        | MetaOp::StageSourcePage { .. }
        | MetaOp::ClassifyStagedWrite { .. } => Err(unsupported::stage_write()),
        MetaOp::DropTxnOverlay { .. } => Err(unsupported::drop_txn_overlay()),
        MetaOp::MarkSavepoint { .. } => Err(unsupported::mark_savepoint()),
        MetaOp::RollbackToSavepoint { .. } => Err(unsupported::rollback_to_savepoint()),
        MetaOp::ResolveTxnPart { .. } => Err(unsupported::resolve_txn_part()),
        MetaOp::ReadRedoStreamPage { .. } => Err(unsupported::read_redo_stream_page()),
        MetaOp::ApplyTransactionRedo { .. } => Err(unsupported::apply_transaction_redo()),
        MetaOp::CalvinResolve { .. } => Err(unsupported::calvin("CalvinResolve")),
        MetaOp::CalvinDrop { .. } => Err(unsupported::calvin("CalvinDrop")),
        MetaOp::CalvinStagePart { .. } => Err(unsupported::calvin("CalvinStagePart")),
        MetaOp::CalvinStageFinish { .. } => Err(unsupported::calvin("CalvinStageFinish")),
        MetaOp::VerifyHashChain { .. } => Err(unsupported::verify_hash_chain()),
        MetaOp::PurgeVersionsBelow { horizon, .. } => {
            Err(unsupported::purge_versions_below(*horizon))
        }
        MetaOp::RestoreRedo(_) => Err(unsupported::restore_redo()),
        MetaOp::SyncRefuse { collection, .. } => Err(unsupported::sync_refuse(collection)),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_types::timeseries::{
        AggFunction, AggregateExpr, ContinuousAggregateDef, MetricSample, RefreshPolicy,
    };
    use nodedb_types::value::Value;
    use nodedb_types::{DatabaseId, QualifiedCollection, SystemTimeScope};

    use super::*;
    use crate::query::engine::test_engine;

    async fn run<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        op: MetaOp,
    ) -> Result<QueryResult, LiteError> {
        dispatch(engine, None, &op)?.await
    }

    fn collection(name: &str) -> QualifiedCollection {
        QualifiedCollection::new(DatabaseId::DEFAULT, name)
    }

    /// One sample every second for five minutes, from `base`.
    fn ingest_five_minutes<S: StorageEngine>(engine: &LiteQueryEngine<S>, base: i64) {
        let mut ts = engine.timeseries.lock().expect("timeseries lock");
        for i in 0..300 {
            ts.ingest_metric(
                "cpu",
                "cpu",
                vec![],
                MetricSample {
                    timestamp_ms: base + i * 1_000,
                    value: 1.0,
                },
            );
        }
        ts.flush("cpu").expect("flush");
    }

    fn one_minute_aggregate() -> ContinuousAggregateDef {
        ContinuousAggregateDef {
            database_id: DatabaseId::DEFAULT.as_u64(),
            name: "cpu_1m".into(),
            source: "cpu".into(),
            bucket_interval: "60000ms".into(),
            bucket_interval_ms: 60_000,
            group_by: vec![],
            aggregates: vec![AggregateExpr {
                function: AggFunction::Count,
                source_column: "*".into(),
                output_column: "row_count".into(),
            }],
            refresh_policy: RefreshPolicy::OnFlush,
            retention_period_ms: 120_000,
            stale: false,
            incarnation: nodedb_types::Hlc::ZERO,
        }
    }

    /// Retention drops at the cutoff `decided_ms` names, never at the clock.
    #[tokio::test]
    async fn aggregate_retention_cuts_at_decided_ms() {
        let engine = test_engine().await;
        let base = 1_700_000_040_000;
        run(
            &engine,
            MetaOp::RegisterContinuousAggregate {
                def: one_minute_aggregate(),
            },
        )
        .await
        .expect("register");
        ingest_five_minutes(&engine, base);

        // At `base` every bucket is inside the 2-minute retention.
        let kept = run(
            &engine,
            MetaOp::ApplyContinuousAggRetention { decided_ms: base },
        )
        .await
        .expect("retention at base");
        assert_eq!(kept.rows_affected, 0);

        let dropped = run(
            &engine,
            MetaOp::ApplyContinuousAggRetention {
                decided_ms: base + 5 * 60_000,
            },
        )
        .await
        .expect("retention five minutes on");
        assert!(dropped.rows_affected > 0);
    }

    /// Timeseries retention drops at `decided_ms - max_age_ms`.
    #[tokio::test]
    async fn timeseries_retention_cuts_at_decided_ms() {
        let engine = test_engine().await;
        let base = 1_700_000_000_000;
        ingest_five_minutes(&engine, base);
        let retention = |decided_ms| MetaOp::EnforceTimeseriesRetention {
            collection: collection("cpu"),
            max_age_ms: 60_000,
            decided_ms,
            aggregates: Vec::new(),
        };
        let kept = run(&engine, retention(base))
            .await
            .expect("retention at base");
        assert_eq!(kept.rows[0][0], Value::Integer(0));
        let dropped = run(&engine, retention(base + 10 * 60_000))
            .await
            .expect("retention ten minutes on");
        assert_eq!(dropped.rows[0][0], Value::Integer(1));
    }

    /// The last-value reads answer only the current scope.
    #[tokio::test]
    async fn last_value_at_a_cut_is_refused() {
        let engine = test_engine().await;
        let at_cut = MetaOp::QueryLastValue {
            collection: collection("cpu"),
            series_id: 0,
            system_time: SystemTimeScope::AsOf(1_000),
        };
        assert!(matches!(
            run(&engine, at_cut).await,
            Err(LiteError::Unsupported { .. })
        ));
        let all_at_cut = MetaOp::QueryLastValues {
            collection: collection("cpu"),
            system_time: SystemTimeScope::AllVersions,
        };
        assert!(matches!(
            run(&engine, all_at_cut).await,
            Err(LiteError::Unsupported { .. })
        ));
    }

    /// The installed set is the one statements resolve against, and the
    /// one a reopen loads.
    #[tokio::test]
    async fn set_custom_crs_set_stores_and_replaces_the_set() {
        let engine = test_engine().await;
        let before = engine.crs.snapshot();
        let srid = nodedb_crs::Srid::new(910_030).expect("user code");
        let def = nodedb_crs::parse_proj_string(srid, "tm", "+proj=tmerc +lon_0=101 +ellps=GRS80")
            .expect("parses");
        let mut set = nodedb_crs::CustomCrsSet::new();
        set.define(def).expect("define");
        run(&engine, MetaOp::SetCustomCrsSet { set: set.clone() })
            .await
            .expect("set");
        assert!(!Arc::ptr_eq(&before, &engine.crs.snapshot()));
        assert_eq!(*engine.crs.snapshot(), set);

        let reopened = crate::crs::CrsCatalog::new();
        reopened.load(&*engine.storage).await.expect("load");
        assert_eq!(*reopened.snapshot(), set);
    }

    #[tokio::test]
    async fn cluster_only_ops_are_refused() {
        let engine = test_engine().await;
        let ops = [
            MetaOp::KvDueExpiries {
                limit: 10,
                skip_databases: Vec::new(),
            },
            MetaOp::PurgeTenant {
                tenant_id: 0,
                collections: vec!["cpu".into()],
                vshards: vec![0],
            },
            MetaOp::ListTenantCollections { tenant_id: 0 },
            MetaOp::InstallAggregateImage {
                root: "cpu".into(),
                image: Vec::new(),
            },
            MetaOp::RefreshGraphCount {
                hosted_vshards: Vec::new(),
            },
            MetaOp::QueryStorageBytes {
                led_vshards: Vec::new(),
            },
            MetaOp::SyncRefuse {
                collection: nodedb_types::QualifiedCollection::new(
                    nodedb_types::DatabaseId::DEFAULT,
                    "cpu",
                ),
                provenance: nodedb_types::sync::wire::SyncProvenance {
                    producer_id: 1,
                    epoch: 1,
                    stream_id: 1,
                    seq: 1,
                },
                violation: nodedb_types::sync::violation::ViolationType::PermissionDenied,
            },
        ];
        for op in ops {
            assert!(
                matches!(
                    run(&engine, op.clone()).await,
                    Err(LiteError::Unsupported { .. })
                ),
                "{op:?}"
            );
        }
    }
}
