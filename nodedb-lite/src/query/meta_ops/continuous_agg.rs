// SPDX-License-Identifier: Apache-2.0
//! Continuous aggregate meta-ops.

use std::sync::Arc;

use nodedb_physical::physical_plan::AggregateIncarnation;
use nodedb_types::result::QueryResult;
use nodedb_types::timeseries::continuous_agg::ContinuousAggregateDef;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::timeseries::engine::{
    LiteContinuousAggManager, TimeseriesEngine, TimeseriesPublished,
};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

pub(in crate::query) enum AggView<'a> {
    Pinned(Arc<TimeseriesPublished>),
    Live(std::sync::MutexGuard<'a, TimeseriesEngine>),
}

impl AggView<'_> {
    pub(in crate::query) fn mgr(&self) -> &LiteContinuousAggManager {
        match self {
            Self::Pinned(published) => published.continuous_agg_mgr(),
            Self::Live(ts) => &ts.continuous_agg_mgr,
        }
    }
}

pub(in crate::query) fn agg_view<'a, S: StorageEngine>(
    engine: &'a LiteQueryEngine<S>,
    collection: Option<&str>,
) -> Result<AggView<'a>, LiteError> {
    engine.fts_state.commits.check_readable()?;
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
        match collection {
            Some(name) => pin.check_collection(name)?,
            None => pin.check_active()?,
        }
        if let Some(published) = pin.timeseries() {
            return Ok(AggView::Pinned(Arc::clone(published)));
        }
    }
    Ok(AggView::Live(
        engine
            .timeseries
            .lock()
            .map_err(|_| LiteError::LockPoisoned)?,
    ))
}

enum AggregateMutation {
    Register(ContinuousAggregateDef),
    Unregister(String),
    Retention(i64),
}

async fn modify_aggregate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    mutation: AggregateMutation,
) -> Result<usize, LiteError> {
    use std::sync::Arc;
    let mut prepared =
        crate::engine::timeseries::engine::prepared::PreparedTimeseriesMutation::prepare(
            Arc::clone(&engine.timeseries),
            &engine.fts_state.commits,
        )
        .await?;
    let dropped = apply_aggregate(&mut prepared.candidate, mutation)?;
    prepared
        .commit(
            Arc::clone(&engine.storage),
            Arc::clone(&engine.fts_state.commits),
            #[cfg(not(target_arch = "wasm32"))]
            Vec::new(),
            Arc::clone(&engine.governor),
            permit,
        )
        .await?;
    Ok(dropped)
}

fn apply_aggregate(
    native: &mut crate::engine::timeseries::engine::TimeseriesEngine,
    mutation: AggregateMutation,
) -> Result<usize, LiteError> {
    let mgr = Arc::make_mut(&mut native.continuous_agg_mgr);
    match mutation {
        AggregateMutation::Register(definition) => {
            mgr.register(definition)?;
            Ok(0)
        }
        AggregateMutation::Unregister(name) => {
            mgr.unregister(&name);
            Ok(0)
        }
        AggregateMutation::Retention(now) => Ok(mgr.apply_retention(now)),
    }
}

/// Refuse a pass that removes partitions of a collection while one of the
/// continuous aggregates rooted at it is not registered here at the
/// incarnation the caller names. The caller retries on its next pass.
pub(crate) fn require_registered_aggregates<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    op: &str,
    aggregates: &[AggregateIncarnation],
) -> Result<(), LiteError> {
    if aggregates.is_empty() {
        return Ok(());
    }
    let ts = agg_view(engine, None)?;
    let mgr = ts.mgr();
    for aggregate in aggregates {
        let registered = mgr
            .get(&aggregate.name)
            .is_some_and(|def| def.incarnation == aggregate.incarnation);
        if !registered {
            return Err(LiteError::ObjectNotReady {
                object: format!("continuous aggregate '{}'", aggregate.name),
                detail: format!(
                    "{op}: continuous aggregate '{}' is not registered at the incarnation \
                     the pass names",
                    aggregate.name
                ),
            });
        }
    }
    Ok(())
}

/// `ContinuousAggregatesRegistered` — boot registered every aggregate. Lite
/// keeps materialized buckets in memory only, so no persisted image of an
/// unregistered aggregate exists to drop.
pub async fn handle_continuous_aggregates_registered() -> Result<QueryResult, LiteError> {
    Ok(QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: 0,
        command: None,
    })
}

/// `RegisterContinuousAggregate` — register a new aggregate definition.
pub async fn handle_register_continuous_aggregate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    def: ContinuousAggregateDef,
) -> Result<QueryResult, LiteError> {
    register_aggregate_admitted(engine, None, def).await
}

/// [`handle_register_continuous_aggregate`] under `permit`, the caller's write admission.
pub(crate) async fn register_aggregate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    def: ContinuousAggregateDef,
) -> Result<QueryResult, LiteError> {
    modify_aggregate(engine, permit, AggregateMutation::Register(def.clone())).await?;
    Ok(QueryResult {
        columns: vec!["name".into()],
        rows: vec![vec![Value::String(def.name)]],
        rows_affected: 1,
        command: None,
    })
}

/// `UnregisterContinuousAggregate` — remove an aggregate by name.
pub async fn handle_unregister_continuous_aggregate<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    name: &str,
) -> Result<QueryResult, LiteError> {
    unregister_aggregate_admitted(engine, None, name).await
}

/// [`handle_unregister_continuous_aggregate`] under `permit`, the caller's write admission.
pub(crate) async fn unregister_aggregate_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    name: &str,
) -> Result<QueryResult, LiteError> {
    modify_aggregate(
        engine,
        permit,
        AggregateMutation::Unregister(name.to_owned()),
    )
    .await?;
    Ok(QueryResult {
        columns: vec!["name".into()],
        rows: vec![vec![Value::String(name.to_owned())]],
        rows_affected: 1,
        command: None,
    })
}

/// `ListContinuousAggregates` — list all registered aggregate names.
pub async fn handle_list_continuous_aggregates<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
) -> Result<QueryResult, LiteError> {
    let ts = agg_view(engine, None)?;
    let names: Vec<Vec<Value>> = ts
        .mgr()
        .list()
        .into_iter()
        .map(|n| vec![Value::String(n.to_owned())])
        .collect();
    Ok(QueryResult {
        columns: vec!["name".into()],
        rows: names,
        rows_affected: 0,
        command: None,
    })
}

/// `ApplyContinuousAggRetention` — drop materialized buckets older than each
/// aggregate's configured retention period at `decided_ms`.
///
/// `decided_ms` is the one clock read the sender took, so a repeat of the
/// same request drops at the same cutoff.
pub async fn handle_apply_continuous_agg_retention<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    decided_ms: i64,
) -> Result<QueryResult, LiteError> {
    retain_aggregates_admitted(engine, None, decided_ms).await
}

/// [`handle_apply_continuous_agg_retention`] under `permit`, the caller's write admission.
pub(crate) async fn retain_aggregates_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&TextMutationPermit>,
    decided_ms: i64,
) -> Result<QueryResult, LiteError> {
    let dropped =
        modify_aggregate(engine, permit, AggregateMutation::Retention(decided_ms)).await?;
    Ok(QueryResult {
        columns: vec!["dropped_buckets".into()],
        rows: vec![vec![Value::Integer(dropped as i64)]],
        rows_affected: dropped as u64,
        command: None,
    })
}

/// `QueryAggregateWatermark` — return the highest bucket_ts for an aggregate.
pub async fn handle_query_aggregate_watermark<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    aggregate_name: &str,
) -> Result<QueryResult, LiteError> {
    let ts = agg_view(engine, None)?;
    let mgr = ts.mgr();
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin()
        && let Some(def) = mgr.get(aggregate_name)
    {
        pin.check_collection(&def.source)?;
    }
    let wm = mgr.watermark(aggregate_name);
    Ok(QueryResult {
        columns: vec!["watermark_ms".into()],
        rows: vec![vec![Value::Integer(wm)]],
        rows_affected: 0,
        command: None,
    })
}

/// `QueryLastValues` — read the most-recent materialized bucket per group key
/// from each registered continuous aggregate backed by `collection`.
///
/// Iterates all aggregates whose source matches `collection`, picks the
/// highest-`bucket_ts` bucket for each group key, and returns one row per
/// `(aggregate_name, group_key, bucket_ts, <agg_col>, ...)`. Returns
/// `BadRequest` when no aggregates are registered for this collection so
/// callers fail loudly instead of silently getting zero rows.
pub async fn handle_query_aggregate_last_values<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<QueryResult, LiteError> {
    let ts = agg_view(engine, Some(collection))?;
    let mgr = ts.mgr();

    // Collect aggregates that source from this collection.
    let agg_names: Vec<String> = mgr
        .list()
        .into_iter()
        .filter(|name| mgr.get(name).is_some_and(|d| d.source == collection))
        .map(|s| s.to_owned())
        .collect();

    if agg_names.is_empty() {
        return Err(LiteError::BadRequest {
            detail: format!(
                "no continuous aggregates registered for collection '{collection}'; \
                 register one via RegisterContinuousAggregate before querying last values"
            ),
        });
    }

    // Columns: agg_name, group_key, bucket_ts, plus per-agg output columns.
    // We emit one row per (agg_name, group_key) using the most-recent bucket.
    let mut rows: Vec<Vec<Value>> = Vec::new();

    for agg_name in &agg_names {
        let all_buckets = mgr.query_all(agg_name);
        // query_all returns buckets sorted by (bucket_ts, group_key) ascending.
        // To get the last value per group_key, scan in reverse and take the
        // first occurrence of each group_key.
        let mut seen_groups = std::collections::HashSet::new();
        for bucket in all_buckets.into_iter().rev() {
            if seen_groups.insert(bucket.group_key.clone()) {
                let def = match mgr.get(agg_name) {
                    Some(d) => d,
                    None => continue,
                };
                let mut row = vec![
                    Value::String(agg_name.clone()),
                    Value::String(bucket.group_key.clone()),
                    Value::Integer(bucket.bucket_ts),
                ];
                for (acc, expr) in bucket.accumulators.iter().zip(def.aggregates.iter()) {
                    row.push(acc.result(&expr.function)?);
                }
                rows.push(row);
            }
        }
    }

    Ok(QueryResult {
        columns: vec![
            "agg_name".into(),
            "group_key".into(),
            "bucket_ts".into(),
            "value".into(),
        ],
        rows,
        rows_affected: 0,
        command: None,
    })
}

/// `QueryLastValue` — read the single most-recent materialized bucket for
/// `series_id` (treated as an aggregate name index or direct aggregate name
/// lookup) from the continuous aggregate backed by `collection`.
///
/// In Lite, `series_id` indexes into the list of aggregates registered for
/// `collection` (0-based). The most-recent bucket across all group keys is
/// returned. Returns `BadRequest` when no matching aggregate exists.
pub async fn handle_query_aggregate_last_value<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    series_id: u64,
) -> Result<QueryResult, LiteError> {
    let ts = agg_view(engine, Some(collection))?;
    let mgr = ts.mgr();

    let agg_names: Vec<String> = mgr
        .list()
        .into_iter()
        .filter(|name| mgr.get(name).is_some_and(|d| d.source == collection))
        .map(|s| s.to_owned())
        .collect();

    let agg_name = agg_names
        .get(series_id as usize)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!(
                "series_id {series_id} out of range: collection '{collection}' has {} \
             registered continuous aggregates",
                agg_names.len()
            ),
        })?;

    let all_buckets = mgr.query_all(agg_name);
    let bucket = all_buckets.last().ok_or_else(|| LiteError::BadRequest {
        detail: format!(
            "continuous aggregate '{agg_name}' has no materialized buckets yet; \
             ingest data into '{collection}' to populate it"
        ),
    })?;

    let def = mgr.get(agg_name).ok_or_else(|| LiteError::BadRequest {
        detail: format!("continuous aggregate '{agg_name}' definition not found"),
    })?;

    let mut row = vec![
        Value::String(agg_name.clone()),
        Value::String(bucket.group_key.clone()),
        Value::Integer(bucket.bucket_ts),
    ];
    for (acc, expr) in bucket.accumulators.iter().zip(def.aggregates.iter()) {
        row.push(acc.result(&expr.function)?);
    }

    Ok(QueryResult {
        columns: vec![
            "agg_name".into(),
            "group_key".into(),
            "bucket_ts".into(),
            "value".into(),
        ],
        rows: vec![row],
        rows_affected: 0,
        command: None,
    })
}
