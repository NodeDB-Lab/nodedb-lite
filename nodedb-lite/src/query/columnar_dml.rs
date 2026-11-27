//! Columnar-engine DML dispatch for the Lite query layer.
//!
//! INSERT for columnar collections converts SQL values to `nodedb_types::Value`
//! in schema column order, then delegates to `ColumnarEngine::insert`.
//! UPDATE and DELETE target the rows the WHERE names by key, or else every
//! row it matches, and keep the text index in step.

use std::collections::HashMap;

use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::{SqlExpr, SqlValue};
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::manager::TextStamp;
use crate::engine::fts::ordinal_admission::{OrdinalAdmission, SystemStamp};
use crate::error::LiteError;
use crate::query::assignments::{
    coerce_to_columns, convert_typed_assignments, has_expr, resolve_updates, row_object,
};
use crate::storage::engine::StorageEngine;

use super::coerce::{build_row, coerce_sql_value};
use super::engine::LiteQueryEngine;
use super::text_index::{index_columnar_rows, remove_columnar_rows};
use super::visitor::scan_post::filter_mask;

/// Insert rows into a columnar collection.
///
/// Each `row` is a list of `(column_name, SqlValue)` pairs. Values are
/// coerced to match the schema column type and ordered by schema position.
/// Returns the result and stored rows for durable outbound enqueue.
/// Declared duplicate keys are checked across the batch before writing.
///
/// The insert runs under write admission.
pub async fn insert_columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    if_absent: bool,
) -> Result<(QueryResult, Vec<Vec<nodedb_types::Value>>), LiteError> {
    let guard = engine.fts_state.admit_mutation().await?;
    let result = insert_admitted(
        engine,
        guard.ordinal_admission(),
        collection,
        rows,
        if_absent,
    )
    .await;
    guard.finish(result)
}

async fn insert_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    if_absent: bool,
) -> Result<(QueryResult, Vec<Vec<nodedb_types::Value>>), LiteError> {
    let columnar = &engine.columnar;
    let schema = columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    let identity = super::columnar_identity::IdentityPolicy::load(
        engine.storage.as_ref(),
        collection,
        &schema,
    )
    .await?;
    let values = rows
        .iter()
        .map(|pairs| {
            let mut values = build_row(pairs, &schema.columns)?;
            identity.materialize(&mut values);
            Ok(values)
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    let written = columnar
        .insert_durable_batch(
            collection,
            values,
            identity.declared || if_absent,
            if_absent,
            SystemStamp::Fresh(admission),
        )
        .await?;
    let affected = written.len() as u64;

    Ok((
        QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: affected,
            command: Some("INSERT".into()),
        },
        written,
    ))
}

fn columnar_schema<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<(ColumnarSchema, usize), LiteError> {
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;
    let pk_idx = schema
        .columns
        .iter()
        .position(|c| c.primary_key)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("columnar collection '{collection}' has no primary key column"),
        })?;
    Ok((schema, pk_idx))
}

/// The rows of a columnar collection a statement targets: the rows whose
/// key the WHERE names, or else every row the WHERE matches.
async fn target_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    schema: &ColumnarSchema,
    pk_idx: usize,
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<Vec<Vec<Value>>, LiteError> {
    let rows = engine.columnar.list_rows(collection).await?;
    if !target_keys.is_empty() {
        let pk_type = &schema.columns[pk_idx].column_type;
        let wanted = target_keys
            .iter()
            .map(|k| coerce_sql_value(k, pk_type))
            .collect::<Result<Vec<Value>, _>>()?;
        return Ok(rows
            .into_iter()
            .filter(|row| {
                // A NULL key equals no row.
                row.get(pk_idx).is_some_and(|pk| {
                    wanted
                        .iter()
                        .any(|key| crate::query::value_utils::key_equals(pk, key))
                })
            })
            .collect());
    }
    let keep = filter_mask(
        &QueryResult {
            columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
            rows: rows.clone(),
            rows_affected: 0,
            command: None,
        },
        filters,
        &engine.crs_context(),
    )?;
    Ok(rows
        .into_iter()
        .zip(keep)
        .filter_map(|(row, keep)| keep.then_some(row))
        .collect())
}

/// Update the targeted rows of a columnar collection.
///
/// A literal coerces to its column's type once. Any other right-hand side
/// evaluates against each row's pre-image, so one assignment never sees
/// another. Every post-image is built before the first row changes, so an
/// assignment that fails leaves every row unchanged.
///
/// The update runs under write admission.
pub async fn update_columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    assignments: &[(String, SqlExpr)],
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    let guard = engine.fts_state.admit_mutation().await?;
    let result = update_admitted(
        engine,
        guard.ordinal_admission(),
        collection,
        assignments,
        filters,
        target_keys,
    )
    .await;
    guard.finish(result)
}

async fn update_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    collection: &str,
    assignments: &[(String, SqlExpr)],
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    let (schema, pk_idx) = columnar_schema(engine, collection)?;
    for (field, _) in assignments {
        if !schema.columns.iter().any(|c| c.name == *field) {
            return Err(LiteError::BadRequest {
                detail: format!("columnar collection '{collection}' has no column '{field}'"),
            });
        }
    }
    let updates = convert_typed_assignments(assignments, &schema.columns)?;
    let shared = if has_expr(&updates) {
        None
    } else {
        let resolved = resolve_updates(
            &updates,
            &Value::Object(HashMap::new()),
            &engine.crs_context(),
        )?;
        Some(coerce_to_columns(resolved, &schema.columns)?)
    };

    let mut planned: Vec<(Value, Vec<Value>)> = Vec::new();
    for row in target_rows(engine, collection, &schema, pk_idx, filters, target_keys).await? {
        let Some(pk) = row.get(pk_idx).cloned() else {
            continue;
        };
        let resolved = match &shared {
            Some(resolved) => resolved.clone(),
            None => {
                let current = row_object(&schema.columns, &row);
                let resolved = resolve_updates(&updates, &current, &engine.crs_context())?;
                coerce_to_columns(resolved, &schema.columns)?
            }
        };
        let mut new_values = row;
        for (field, value) in resolved {
            if let Some(idx) = schema.columns.iter().position(|c| c.name == field)
                && let Some(slot) = new_values.get_mut(idx)
            {
                *slot = value;
            }
        }
        planned.push((pk, new_values));
    }

    // One ordinal for the statement: each old version ends there.
    let stamp = crate::runtime::next_system_ordinal(admission);
    let written = engine
        .columnar
        .update_durable_batch(collection, planned, stamp)
        .await?;
    index_columnar_rows(
        engine,
        collection,
        written.iter().map(Vec::as_slice),
        TextStamp::transient(stamp),
    )?;
    Ok(QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: written.len() as u64,
        command: Some("UPDATE".into()),
    })
}

/// Delete the targeted rows of a columnar collection, under write admission.
pub async fn delete_columnar<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    let guard = engine.fts_state.admit_mutation().await?;
    let result = delete_admitted(
        engine,
        guard.ordinal_admission(),
        collection,
        filters,
        target_keys,
    )
    .await;
    guard.finish(result)
}

async fn delete_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    admission: OrdinalAdmission<'_>,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    let (schema, pk_idx) = columnar_schema(engine, collection)?;
    // One ordinal for the statement: each removed row ends there.
    let stamp = crate::runtime::next_system_ordinal(admission);
    let keys = target_rows(engine, collection, &schema, pk_idx, filters, target_keys)
        .await?
        .into_iter()
        .filter_map(|row| row.get(pk_idx).cloned())
        .collect();
    let removed = engine
        .columnar
        .delete_durable_batch(collection, keys, stamp)
        .await?;
    remove_columnar_rows(engine, collection, &removed, TextStamp::transient(stamp))?;
    Ok(QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: removed.len() as u64,
        command: Some("DELETE".into()),
    })
}
