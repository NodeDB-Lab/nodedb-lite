// SPDX-License-Identifier: Apache-2.0
//! TimeseriesOp dispatch for the Lite physical visitor.

use nodedb_physical::physical_plan::TimeseriesOp;
use nodedb_types::RlsWriteCheck;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::timeseries_ops;
use crate::storage::engine::StorageEngine;

use super::LitePhysicalFut;
use super::policy::deny_policy;

pub(super) fn dispatch<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &TimeseriesOp,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    match op {
        TimeseriesOp::Scan {
            collection,
            time_range,
            projection,
            limit,
            filters,
            bucket_interval_ms,
            group_by,
            aggregates,
            gap_fill,
            computed_columns,
            rls_filters,
            system_time,
            valid_at_ms,
            sort_keys,
            having,
            tiering,
            output_columns,
        } => {
            let name = collection.as_str();
            timeseries_ops::scope::require_current("TimeseriesOp::Scan", name, *system_time)?;
            timeseries_ops::scope::require_no_valid_time("TimeseriesOp::Scan", name, *valid_at_ms)?;
            deny_policy(
                "TimeseriesOp::Scan",
                None,
                &[rls_filters.as_slice()],
                &RlsWriteCheck::NoPolicyApplies,
            )?;
            // The Lite engine stores `(ts, value, series_id)` per sample. It
            // holds no tag column to filter or group on, and evaluates no
            // computed column. A plan that names one is refused.
            if !filters.is_empty() || !group_by.is_empty() || !computed_columns.is_empty() {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "WHERE, GROUP BY on a column, and computed columns are not supported \
                         on the timeseries scan of '{name}' in Lite"
                    ),
                });
            }
            // The Lite scan has no HAVING stage: the SQL visitor filters the
            // grouped rows itself and sends none here. A plan that carries
            // HAVING is refused, never answered unfiltered.
            if !having.is_empty() {
                return Err(LiteError::Unsupported {
                    detail: "HAVING on the timeseries scan operator is not supported in Lite"
                        .into(),
                });
            }
            // Lite keeps no downsample tiers, so a tier layout cannot be read.
            if tiering.is_some() {
                return Err(LiteError::Unsupported {
                    detail: "AUTO_TIER reads are not supported on the timeseries engine in Lite"
                        .into(),
                });
            }
            // Lite's timeseries scan has no ordering stage — `ScanParams`
            // carries no sort keys, so rows come back in the engine's natural
            // order. Empty `sort_keys` means exactly that and is fine; anything
            // else must be REFUSED rather than dropped, or an `ORDER BY` would
            // silently return correctly-filtered rows in the wrong order. This
            // is the seam to implement ordering at if Lite ever grows it.
            if !sort_keys.is_empty() {
                return Err(LiteError::Unsupported {
                    detail: "ORDER BY is not supported on the timeseries engine in Lite".into(),
                });
            }
            // Lite's bucketed scan fills gaps in a single pass. Interpolating
            // strategies need a forward pass, so they are refused up front
            // rather than answered with NULL buckets.
            timeseries_ops::reads::reject_unsupported_gap_fill(gap_fill)?;
            let col = collection.clone();
            let params = timeseries_ops::reads::ScanParams {
                time_range: *time_range,
                projection: projection.clone(),
                limit: *limit,
                bucket_interval_ms: *bucket_interval_ms,
                aggregates: aggregates.clone(),
                gap_fill: gap_fill.clone(),
                output_columns: output_columns.clone(),
            };
            Ok(Box::pin(async move {
                timeseries_ops::reads::scan(engine, col.as_str(), params)
            }))
        }

        TimeseriesOp::Ingest {
            collection,
            payload,
            format,
            wal_lsn,
            // Native samples carry no surrogate.
            surrogates: _,
            provenance: _,
            rls_write_check,
            returning,
            rls_filters,
        } => {
            let check = rls_write_check.clone();
            let returning = returning.clone();
            let filters = rls_filters.clone();
            let col = collection.clone();
            let pay = payload.clone();
            let fmt = format.clone();
            let lsn = *wal_lsn;
            Ok(Box::pin(async move {
                let (result, _) = timeseries_ops::writes::ingest_with_options(
                    engine,
                    col.as_str(),
                    &pay,
                    &fmt,
                    lsn,
                    permit,
                    crate::query::document_ops::unit::DocumentWriteOptions {
                        returning: returning.as_ref(),
                        sql_returning: None,
                        read_filters: &filters,
                        write_check: &check,
                        command: "INSERT",
                    },
                )
                .await?;
                Ok(result)
            }))
        }

        TimeseriesOp::Truncate {
            collection,
            restart_identity,
        } => {
            let col = collection.clone();
            let restart = *restart_identity;
            Ok(Box::pin(async move {
                crate::query::txn::truncate::stage::truncate(
                    engine,
                    permit,
                    crate::query::txn::truncate::stage::TruncateTarget {
                        collection: col.as_str(),
                        engine: nodedb_sql::types::query::EngineType::Timeseries,
                        #[cfg(feature = "columnar")]
                        mode: crate::engine::columnar::TruncateMode::Now,
                        restart_identity: restart,
                    },
                )
                .await
            }))
        }

        // Lite folds each flush into its continuous aggregates as the flush
        // runs. It has no replicated refresh cut to apply.
        TimeseriesOp::RefreshAggregate { collection, cut } => Err(LiteError::Unsupported {
            detail: format!(
                "TimeseriesOp::RefreshAggregate of '{}' on '{collection}': a replicated \
                 refresh cut is not supported in Lite",
                cut.aggregate
            ),
        }),

        TimeseriesOp::Partitions { collection, action } => Err(LiteError::Unsupported {
            detail: format!(
                "TimeseriesOp::Partitions ({action:?}) on '{collection}': partition listing \
                 and rewrite are not supported in Lite"
            ),
        }),

        // Lite never resolves a continuous aggregate as a relation, so it
        // has no read of one to answer.
        TimeseriesOp::ReadAggregate {
            collection,
            aggregate,
            system_time: _,
        } => Err(LiteError::Unsupported {
            detail: format!(
                "TimeseriesOp::ReadAggregate of '{aggregate}' on '{collection}': reading a \
                 continuous aggregate as a relation is not supported in Lite"
            ),
        }),

        // Origin resolves a cross-vshard ingest before proposing it. Lite's
        // single-node engine resolves every write directly, so it never emits
        // this shape and cannot interpret one.
        TimeseriesOp::ResolveIngest(_) => Err(LiteError::Unsupported {
            detail: "TimeseriesOp::ResolveIngest is the resolve-before-propose wire \
                     shape of Origin's cross-vshard write path, which Lite's \
                     single-node engine never emits or needs to interpret"
                .into(),
        }),
    }
}
