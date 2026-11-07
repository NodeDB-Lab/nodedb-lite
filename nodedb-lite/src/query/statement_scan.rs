//! Materialized relation reads before storage and index selection.

use nodedb_sql::types::SqlPlan;
use nodedb_types::Value;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::storage::engine::StorageEngine;

use super::engine::LiteQueryEngine;
use super::statement_rows::{ExecutionContext, RowShape};
use super::visitor::scan_post::{ScanPostArgs, apply_scan_post_processing_shaped};

pub(super) fn bound_read<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    plan: &SqlPlan,
    context: &ExecutionContext<'_>,
) -> Result<Option<QueryResult>, LiteError> {
    match plan {
        SqlPlan::Scan {
            collection,
            filters,
            sort_keys,
            window_functions,
            projection,
            limit,
            offset,
            distinct,
            temporal,
            ..
        } => {
            let Some(bound) = context.rows.get(collection) else {
                return Ok(None);
            };
            if temporal.is_temporal() {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "materialized relation '{collection}' has no temporal storage. Read its body with the required time scope"
                    ),
                });
            }
            let result = apply_scan_post_processing_shaped(
                (*bound).clone(),
                ScanPostArgs {
                    filters,
                    sort_keys,
                    window_specs: window_functions,
                    projection,
                    sequences: engine.sequences(),
                    limit: *limit,
                    offset: *offset,
                    distinct: *distinct,
                    crs: &engine.crs_context(),
                },
                RowShape::Relational,
            )?;
            Ok(Some(result))
        }
        SqlPlan::PointGet {
            collection,
            key_column,
            key_value,
            projection,
            ..
        } => {
            let Some(bound) = context.rows.get(collection) else {
                return Ok(None);
            };
            let index = bound
                .columns
                .iter()
                .position(|column| column == key_column)
                .ok_or_else(|| LiteError::BadRequest {
                    detail: format!(
                        "materialized relation '{collection}' has no key column '{key_column}'"
                    ),
                })?;
            let key = super::filter_convert::sql_value_to_value(key_value)?;
            let result = QueryResult {
                columns: bound.columns.clone(),
                rows: bound
                    .rows
                    .iter()
                    .filter(|row| !matches!(key, Value::Null) && row.get(index) == Some(&key))
                    .cloned()
                    .collect(),
                rows_affected: bound.rows_affected,
                command: bound.command.clone(),
            };
            let result = apply_scan_post_processing_shaped(
                result,
                ScanPostArgs {
                    filters: &[],
                    sort_keys: &[],
                    window_specs: &[],
                    projection,
                    sequences: engine.sequences(),
                    limit: None,
                    offset: 0,
                    distinct: false,
                    crs: &engine.crs_context(),
                },
                RowShape::Relational,
            )?;
            Ok(Some(result))
        }
        _ => Ok(None),
    }
}

pub(super) fn guard_stored_leaf(
    plan: &SqlPlan,
    context: &ExecutionContext<'_>,
) -> Result<(), LiteError> {
    if context.rows.is_empty() {
        return Ok(());
    }
    if let SqlPlan::ArrayElementwise(plan) = plan {
        for name in [&plan.left, &plan.right] {
            if context.rows.get(name).is_some() {
                return Err(LiteError::Unsupported {
                    detail: format!(
                        "array elementwise operation cannot read materialized relation '{name}'"
                    ),
                });
            }
        }
    }
    let collection = match plan {
        SqlPlan::VectorSearch { collection, .. }
        | SqlPlan::MultiVectorSearch { collection, .. }
        | SqlPlan::SparseSearch { collection, .. }
        | SqlPlan::SpatialScan { collection, .. }
        | SqlPlan::Update { collection, .. }
        | SqlPlan::Delete { collection, .. }
        | SqlPlan::Truncate { collection, .. } => Some(collection.as_str()),
        SqlPlan::TextSearch(plan) => Some(plan.collection.as_str()),
        SqlPlan::HybridSearch(plan) => Some(plan.collection.as_str()),
        SqlPlan::HybridSearchTriple(plan) => Some(plan.collection.as_str()),
        SqlPlan::DocumentIndexLookup(plan) => Some(plan.collection.as_str()),
        SqlPlan::RangeScan(plan) => Some(plan.collection.as_str()),
        SqlPlan::TimeseriesScan(plan) => Some(plan.collection.as_str()),
        SqlPlan::RecursiveScan(plan) => Some(plan.collection.as_str()),
        SqlPlan::ArraySlice(plan) => Some(plan.name.as_str()),
        SqlPlan::ArrayAgg(plan) => Some(plan.name.as_str()),
        SqlPlan::TimeseriesIngest(plan) => Some(plan.collection.as_str()),
        SqlPlan::VectorPrimaryInsert(plan) => Some(plan.collection.as_str()),
        SqlPlan::VectorPrimaryDelete(plan) => Some(plan.collection.as_str()),
        SqlPlan::VectorPrimaryUpdate(plan) => Some(plan.collection.as_str()),
        SqlPlan::VectorPrimaryTruncate(plan) => Some(plan.collection.as_str()),
        SqlPlan::KvInsert(plan) => Some(plan.collection.as_str()),
        SqlPlan::Merge(plan) => Some(plan.target.as_str()),
        SqlPlan::InsertSelect { target, .. } => Some(target.as_str()),
        SqlPlan::UpdateFrom { collection, .. } => Some(collection.as_str()),
        SqlPlan::Insert(plan) => Some(plan.collection.as_str()),
        SqlPlan::Upsert(plan) => Some(plan.collection.as_str()),
        _ => None,
    };
    if let Some(collection) = collection
        && context.rows.get(collection).is_some()
    {
        return Err(LiteError::Unsupported {
            detail: format!(
                "{} cannot read or modify materialized relation '{collection}'. Use a relational scan of its public rows",
                plan.variant_name()
            ),
        });
    }
    Ok(())
}
