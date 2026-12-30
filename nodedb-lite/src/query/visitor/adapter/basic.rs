// SPDX-License-Identifier: Apache-2.0

//! Lowerings for direct-to-engine CRUD ops: `Scan`, `PointGet`, `Insert`,
//! `Upsert`, `Update`, `Delete`, `ConstantResult`. These dispatch straight to
//! `LiteQueryEngine` methods without intermediate planning helpers.

use nodedb_sql::ScanVisitArgs;
use nodedb_sql::types::SqlValue;
use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::query::EngineType;
use nodedb_sql::types_expr::SqlExpr;

use crate::error::LiteError;
use crate::index::IndexEngine;
use crate::query::document_ops::index_reads::index_range_fetch;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::block::TxnBlock;
use crate::query::txn::typed_view::staged_scan;
use crate::query::txn::view::{staged, staged_point};
use crate::query::visitor::index_range::index_range;
use crate::query::visitor::scan_post::{ScanPostArgs, apply_scan_post_processing_shaped};
use crate::storage::engine::StorageEngine;

use super::visitor::LiteFut;

pub(super) fn lower_constant_result<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    columns: &[String],
    values: &[SqlValue],
) -> Result<LiteFut<'a>, LiteError> {
    let columns = columns.to_vec();
    let values = values.to_vec();
    Ok(Box::pin(async move {
        engine.execute_constant_result(&columns, &values).await
    }))
}

pub(in crate::query::visitor) fn lower_scan<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    txn: Option<&'a TxnBlock>,
    args: &ScanVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let collection = args.collection.to_string();
    let engine_type = args.engine;
    let filters = args.filters.to_vec();
    let sort_keys = args.sort_keys.to_vec();
    let window_functions = args.window_functions.to_vec();
    let projection = args.projection.to_vec();
    let limit = args.limit;
    let offset = args.offset;
    let distinct = args.distinct;
    let temporal = *args.temporal;
    // The secondary indexes hold current entries only, so a temporal scan
    // reads its rows from history.
    let index_engine = match engine_type {
        _ if temporal.is_temporal() => None,
        EngineType::DocumentSchemaless => Some(IndexEngine::Document),
        EngineType::DocumentStrict => Some(IndexEngine::Strict),
        EngineType::KeyValue => Some(IndexEngine::KeyValue),
        _ => None,
    };
    let range =
        index_engine.and_then(|kind| index_range(&engine.indexes, &collection, kind, &filters));
    Ok(Box::pin(async move {
        // Compile local RLS before touching storage so missing auth/claims fail closed.
        let rls = engine.rls_read_filters(&collection)?;
        // A bounded indexed field lets the index list the candidate rows;
        // every filter below still applies to them.
        #[cfg(feature = "vector")]
        let vector_primary =
            crate::query::document_ops::reads_vector_primary::declared(engine, &collection).await?;
        #[cfg(not(feature = "vector"))]
        let vector_primary = false;
        // A current schemaless scan inside a block merges the block's own
        // writes. The indexes hold published entries only, so it scans.
        let own_writes = if engine_type == EngineType::DocumentSchemaless
            && !temporal.is_temporal()
            && !vector_primary
        {
            staged(txn, &collection)?
        } else {
            None
        };
        // A current strict or columnar scan inside a block that wrote the
        // collection reads the block's candidate rows in place of the index.
        let typed_own_writes = if temporal.is_temporal() || vector_primary {
            None
        } else {
            staged_scan(engine, txn, &collection, engine_type).await?
        };
        let indexed = match &range {
            _ if vector_primary || own_writes.is_some() || typed_own_writes.is_some() => None,
            Some(r) => {
                index_range_fetch(engine, &r.def, r.lower.as_ref(), r.upper.as_ref()).await?
            }
            None => None,
        };
        let raw = match (typed_own_writes, indexed) {
            (Some(raw), _) | (None, Some(raw)) => raw,
            (None, None) => {
                engine
                    .execute_scan_at(&collection, &engine_type, &temporal)
                    .await?
            }
        };
        let mut raw = match &own_writes {
            Some(rows) => {
                let identity_col =
                    crate::query::document_rows::identity_column(&*engine.storage, &collection)
                        .await?;
                rows.overlay_result(raw, &identity_col)?
            }
            None => raw,
        };
        let crs = engine.crs_context();
        let schemaless = engine_type == EngineType::DocumentSchemaless && !vector_primary;
        crate::auth::policy::filter_query_result(&mut raw, &rls, schemaless, &crs)?;
        apply_scan_post_processing_shaped(
            raw,
            ScanPostArgs {
                filters: &filters,
                sort_keys: &sort_keys,
                window_specs: &window_functions,
                projection: &projection,
                sequences: engine.sequences(),
                limit,
                offset,
                distinct,
                crs: &crs,
            },
            if vector_primary {
                crate::query::statement_rows::RowShape::Relational
            } else {
                crate::query::statement_rows::RowShape::from_engine(engine_type)
            },
        )
    }))
}

pub(super) fn lower_point_get<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    txn: Option<&'a TxnBlock>,
    collection: &str,
    engine_type: EngineType,
    key_column: &str,
    key_value: &SqlValue,
) -> Result<LiteFut<'a>, LiteError> {
    let collection = collection.to_string();
    let key_column = key_column.to_string();
    let key_value = key_value.clone();
    Ok(Box::pin(async move {
        let rls = engine.rls_read_filters(&collection)?;
        let schemaless = engine_type == EngineType::DocumentSchemaless;
        // A row the block wrote answers from its candidate image. A NULL
        // key names no row, so the engine read answers it.
        if engine_type == EngineType::DocumentSchemaless
            && !matches!(key_value, SqlValue::Null)
            && txn.is_some()
        {
            let identity_col =
                crate::query::document_rows::identity_column(&*engine.storage, &collection).await?;
            if let Some(mut result) = staged_point(
                txn,
                &collection,
                &crate::query::coerce::sql_value_to_string(&key_value),
                &identity_col,
            )? {
                crate::auth::policy::filter_query_result(
                    &mut result,
                    &rls,
                    schemaless,
                    &engine.crs_context(),
                )?;
                return Ok(result);
            }
        }
        // A strict or columnar row reads the block's candidate when the block
        // wrote its collection.
        if let Some(mut result) = crate::query::txn::typed_view::staged_point(
            engine,
            txn,
            &collection,
            engine_type,
            &key_column,
            &key_value,
        )
        .await?
        {
            crate::auth::policy::filter_query_result(
                &mut result,
                &rls,
                schemaless,
                &engine.crs_context(),
            )?;
            return Ok(result);
        }
        let mut result = engine
            .execute_point_get(&collection, &engine_type, &key_column, &key_value)
            .await?;
        crate::auth::policy::filter_query_result(
            &mut result,
            &rls,
            schemaless,
            &engine.crs_context(),
        )?;
        Ok(result)
    }))
}

pub(super) fn lower_insert<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    args: nodedb_sql::InsertVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let nodedb_sql::InsertVisitArgs {
        collection,
        engine: engine_type,
        route,
        rows,
        valid_time,
        if_absent,
        primary_key,
        column_schema: _,
        returning,
    } = args;
    let returning = returning.cloned();
    let collection = collection.to_string();
    let rows = rows.to_vec();
    let valid_time = valid_time.to_vec();
    let primary_key = primary_key.map(str::to_string);
    Ok(Box::pin(async move {
        engine
            .execute_insert(
                permit,
                nodedb_sql::InsertVisitArgs {
                    collection: &collection,
                    engine: engine_type,
                    route,
                    rows: &rows,
                    valid_time: &valid_time,
                    if_absent,
                    primary_key: primary_key.as_deref(),
                    column_schema: &[],
                    returning: returning.as_ref(),
                },
            )
            .await
    }))
}

pub(super) struct UpdateLowering<'a> {
    pub collection: &'a str,
    pub engine_type: EngineType,
    pub assignments: &'a [(String, SqlExpr)],
    /// The valid-time change a document update makes to each row.
    pub valid_time: nodedb_physical::physical_plan::ValidTimeChange,
    pub filters: &'a [Filter],
    pub target_keys: &'a [SqlValue],
    pub returning: Option<&'a nodedb_sql::types::ResolvedReturning>,
}

pub(super) fn lower_update<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    request: UpdateLowering<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let UpdateLowering {
        collection,
        engine_type,
        assignments,
        valid_time,
        filters,
        target_keys,
        returning,
    } = request;
    let returning = returning.cloned();
    let collection = collection.to_string();
    let assignments = assignments.to_vec();
    let filters = filters.to_vec();
    let target_keys = target_keys.to_vec();
    Ok(Box::pin(async move {
        if matches!(
            engine_type,
            EngineType::DocumentSchemaless | EngineType::DocumentStrict
        ) {
            return crate::query::visitor::dml::direct::update(
                engine,
                permit,
                crate::query::visitor::dml::direct::DirectUpdate {
                    collection: &collection,
                    assignments: &assignments,
                    valid_time,
                    filters: &filters,
                    keys: &target_keys,
                    returning: returning.as_ref(),
                },
            )
            .await;
        }
        engine
            .execute_update(
                permit,
                &engine_type,
                crate::query::visitor::dml::direct::DirectUpdate {
                    collection: &collection,
                    assignments: &assignments,
                    valid_time,
                    filters: &filters,
                    keys: &target_keys,
                    returning: returning.as_ref(),
                },
            )
            .await
    }))
}

pub(super) fn lower_delete<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    permit: &'a crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    engine_type: EngineType,
    filters: &[Filter],
    target_keys: &[SqlValue],
    returning: Option<&nodedb_sql::types::ResolvedReturning>,
) -> Result<LiteFut<'a>, LiteError> {
    let returning = returning.cloned();
    let collection = collection.to_string();
    let filters = filters.to_vec();
    let target_keys = target_keys.to_vec();
    Ok(Box::pin(async move {
        if matches!(
            engine_type,
            EngineType::DocumentSchemaless | EngineType::DocumentStrict
        ) {
            return crate::query::visitor::dml::direct::delete(
                engine,
                permit,
                &collection,
                &filters,
                &target_keys,
                returning.as_ref(),
            )
            .await;
        }
        engine
            .execute_delete(
                permit,
                &collection,
                &engine_type,
                &filters,
                &target_keys,
                returning.as_ref(),
            )
            .await
    }))
}
