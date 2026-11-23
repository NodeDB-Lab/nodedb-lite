// SPDX-License-Identifier: Apache-2.0

//! Insert/upsert/update/delete/insert_select/merge/update_from/
//! timeseries_ingest: destructures each `*VisitArgs` struct and forwards to
//! the matching `lower_*` function.

use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::query::EngineType;
use nodedb_sql::types::{SqlValue, WriteRoute};
use nodedb_sql::types_expr::SqlExpr;
use nodedb_sql::{InsertVisitArgs, MergeVisitArgs, UpdateFromVisitArgs, UpsertVisitArgs};

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::engine_read::continuous_aggregate_refusal;
use crate::query::visitor::adapter::basic::{lower_delete, lower_insert, lower_update};
use crate::query::visitor::dml::{
    lower_insert_select, lower_merge, lower_update_from, lower_upsert,
};
use crate::query::visitor::kv_dml::{lower_kv_delete, lower_kv_update};
use crate::query::visitor::timeseries::lower_timeseries_ingest;
use crate::storage::engine::StorageEngine;

use super::LiteFut;

pub(super) fn insert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    args: InsertVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    refuse_document_valid_time(
        args.collection,
        args.route == WriteRoute::Document && args.valid_time.iter().any(Option::is_some),
    )?;
    lower_insert(engine, permit, args)
}

pub(super) fn upsert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    args: UpsertVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    refuse_document_valid_time(
        args.collection,
        args.route == WriteRoute::Document
            && (args.valid_time.iter().any(Option::is_some)
                || !args.on_conflict_valid_time.is_unchanged()),
    )?;
    lower_upsert(engine, permit, args)
}

/// Refuse a SQL document write to `collection` that `carries` a valid time.
/// Only a columnar-family write in Lite stores one: a document write would
/// keep `_ts_valid_from` / `_ts_valid_until` as ordinary fields.
pub(super) fn refuse_document_valid_time(collection: &str, carries: bool) -> Result<(), LiteError> {
    if !carries {
        return Ok(());
    }
    Err(LiteError::Unsupported {
        detail: format!(
            "a write to document collection '{collection}' sets _ts_valid_from or \
             _ts_valid_until: Lite does not support valid time on a document write"
        ),
    })
}

pub(super) struct UpdateRequest<'a> {
    pub collection: &'a str,
    pub engine_type: EngineType,
    pub assignments: &'a [(String, SqlExpr)],
    pub filters: &'a [Filter],
    pub target_keys: &'a [SqlValue],
    pub returning: Option<&'a nodedb_sql::types::ResolvedReturning>,
}

pub(super) fn update<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    request: UpdateRequest<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let UpdateRequest {
        collection,
        engine_type,
        assignments,
        filters,
        target_keys,
        returning,
    } = request;
    match engine_type {
        EngineType::KeyValue => lower_kv_update(
            engine,
            collection,
            assignments,
            filters,
            target_keys,
            returning,
        ),
        EngineType::DocumentSchemaless
        | EngineType::DocumentStrict
        | EngineType::Columnar
        | EngineType::Timeseries
        | EngineType::Spatial
        | EngineType::Array => lower_update(
            engine,
            permit,
            crate::query::visitor::adapter::basic::UpdateLowering {
                collection,
                engine_type,
                assignments,
                filters,
                target_keys,
                returning,
            },
        ),
        EngineType::ContinuousAggregate => Err(continuous_aggregate_refusal("UPDATE")),
    }
}

pub(super) fn delete<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    engine_type: EngineType,
    filters: &[Filter],
    target_keys: &[SqlValue],
    returning: Option<&nodedb_sql::types::ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    match engine_type {
        EngineType::KeyValue => {
            lower_kv_delete(engine, collection, filters, target_keys, returning)
        }
        EngineType::DocumentSchemaless
        | EngineType::DocumentStrict
        | EngineType::Columnar
        | EngineType::Timeseries
        | EngineType::Spatial
        | EngineType::Array => lower_delete(
            engine,
            permit,
            collection,
            engine_type,
            filters,
            target_keys,
            returning,
        ),
        EngineType::ContinuousAggregate => Err(continuous_aggregate_refusal("DELETE")),
    }
}

pub(super) fn insert_select<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    target: &str,
    source: &nodedb_sql::types::SqlPlan,
    column_map: &[(String, SqlExpr)],
    source_columns: &[(String, String)],
    returning: Option<&nodedb_sql::types::ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_insert_select(
        engine,
        context,
        target,
        source,
        column_map,
        source_columns,
        returning,
    )
}

pub(super) fn update_from<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: UpdateFromVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_update_from(engine, context, args)
}

pub(super) fn merge<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    context: crate::query::statement_rows::ExecutionContext<'a>,
    args: MergeVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_merge(engine, context, args)
}

pub(super) fn timeseries_ingest<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    returning: Option<&nodedb_sql::types::ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_timeseries_ingest(engine, permit, collection, rows, returning)
}
