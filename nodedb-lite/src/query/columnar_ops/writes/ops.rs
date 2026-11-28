// SPDX-License-Identifier: Apache-2.0
//! Columnar write operations: insert (by intent), update, delete.

use nodedb_physical::physical_plan::columnar::ColumnarInsertIntent;
use nodedb_physical::physical_plan::document::types::UpdateValue;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::manager::TextStamp;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::text_index::index_columnar_rows;
use crate::storage::engine::StorageEngine;

use super::super::reads::row_to_object;
use super::commit::{SourceParts, commit_derived};
use super::derived::{RowDerived, observed_priors};
use super::payload::decode_payload;
use super::remove::{delete_rows, row_key};
use super::replace::{Replacement, replace_rows};
use super::rows::apply_conflict_updates;

/// Parameters for a columnar insert operation.
pub(crate) struct InsertParams<'a> {
    pub(crate) payload: &'a [u8],
    pub(crate) format: &'a str,
    pub(crate) intent: ColumnarInsertIntent,
    pub(crate) on_conflict_updates: &'a [(
        String,
        nodedb_physical::physical_plan::document::types::UpdateValue,
    )],
    pub(crate) surrogates: &'a [nodedb_types::Surrogate],
    pub(crate) schema_bytes: &'a [u8],
    /// System-time ordinal of the first row. Row `i` stamps
    /// `system_from + i`. A fresh stamp reserves a run on the Lite clock.
    pub(crate) system_from: SystemStamp<'a>,
    /// The stamps of a backup-restore re-issue. Lite refuses a non-empty one.
    pub(crate) restored_versions: &'a [nodedb_types::columnar::RestoredVersion],
}

/// Insert rows into a columnar collection.
///
/// Decodes the payload per `format` ("json", "msgpack", "ilp"), respects
/// `intent` (Insert / InsertIfAbsent / InsertUnique / Put). Surrogates are ignored.
///
/// `ColumnarInsertIntent::Restore` answers `LiteError::Unsupported`: only
/// Origin's backup restore emits it, and Lite has no backup restore.
///
/// Returns the `QueryResult` together with the column-ordered rows that were
/// committed with their outbound entries.
///
/// The rows, their R-tree entries and their vector nodes commit in one
/// batch under `permit`. The batch holds the caller's write admission until
/// it resolves and publishes the rows' ordinals.
pub(crate) async fn insert<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    params: InsertParams<'_>,
) -> Result<(QueryResult, Vec<Vec<Value>>), LiteError> {
    let InsertParams {
        payload,
        format,
        intent,
        on_conflict_updates,
        surrogates,
        schema_bytes,
        system_from,
        restored_versions,
    } = params;
    if !restored_versions.is_empty() {
        return Err(restore_refused(collection));
    }
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    // If caller supplied a schema override, decode it and use it for column ordering.
    let effective_schema: ColumnarSchema = if !schema_bytes.is_empty() {
        zerompk::from_msgpack(schema_bytes).map_err(|error| LiteError::Serialization {
            detail: format!("decode columnar schema for '{collection}': {error}"),
        })?
    } else {
        schema
    };

    let col_names: Vec<String> = effective_schema
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let defaults =
        crate::query::columnar_defaults::ColumnarDefaults::new(engine, &effective_schema.columns)?;
    let identity = crate::query::columnar_identity::IdentityPolicy::load(
        engine.storage.as_ref(),
        collection,
        &effective_schema,
    )
    .await?;
    let mut rows = decode_payload(payload, format, &col_names, &|name| defaults.value(name))?;
    for row in &mut rows {
        identity.materialize(row);
    }
    let first_stamp = system_from.first_of(rows.len());

    if matches!(intent, ColumnarInsertIntent::Restore) {
        return Err(restore_refused(collection));
    }
    let _ = surrogates;
    let mut prepared = engine.columnar.prepare_mutation(collection).await?;
    let mark = prepared.effects().len();
    let (inserted_rows, priors) = if matches!(intent, ColumnarInsertIntent::Put) {
        // One candidate resolves the batch: a later row sees an earlier one,
        // row `i` stamps `first_stamp + i`, and a stamp past i64 is refused
        // before any row changes.
        let mut observed = Vec::with_capacity(rows.len());
        let written = prepared
            .upsert_batch_with(
                engine.storage.as_ref(),
                collection,
                &rows,
                SystemStamp::At(first_stamp),
                |_, row_values, stored| {
                    observed.push(stored.map(<[Value]>::to_vec));
                    match stored.filter(|_| !on_conflict_updates.is_empty()) {
                        Some(existing) => {
                            let incoming_obj = row_to_object(&col_names, row_values);
                            apply_conflict_updates(
                                existing.to_vec(),
                                &incoming_obj,
                                on_conflict_updates,
                                &effective_schema.columns,
                                &engine.crs_context(),
                            )
                        }
                        None => Ok(row_values.to_vec()),
                    }
                },
            )
            .await?;
        let staged = prepared.effects().get(mark..).unwrap_or_default();
        (written, observed_priors(collection, staged, observed)?)
    } else {
        // A plain INSERT replaces a stored row of the same key.
        let priors = prepared
            .current_images(engine.storage.as_ref(), collection, &rows)
            .await?;
        let written = prepared.insert_rows(
            collection,
            rows,
            matches!(
                intent,
                ColumnarInsertIntent::InsertUnique | ColumnarInsertIntent::InsertIfAbsent
            ),
            matches!(intent, ColumnarInsertIntent::InsertIfAbsent),
            SystemStamp::At(first_stamp),
        )?;
        (written, priors)
    };
    // The rows and the R-tree entries and vector nodes they derive commit in
    // one batch.
    let derived = RowDerived::of_effects(
        &engine.crs_context(),
        collection,
        &prepared.schema().columns,
        prepared.effects().get(mark..).unwrap_or_default(),
        &priors,
    )?;
    commit_derived(
        SourceParts::of(engine),
        permit,
        collection,
        prepared,
        &inserted_rows,
        derived,
    )
    .await?;
    let affected = inserted_rows.len() as u64;

    // Columnar text keeps no history. The statement's text stamps its first ordinal.
    index_columnar_rows(
        engine,
        collection,
        inserted_rows.iter().map(Vec::as_slice),
        TextStamp::transient(first_stamp),
    )?;
    Ok((
        QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: affected,
            command: Some("INSERT".into()),
        },
        inserted_rows,
    ))
}

/// Update rows matching filter predicates.
///
/// A literal assignment decodes once. An expression assignment evaluates
/// against each matched row's pre-image, so one assignment never observes
/// another. Every post-image is built before the first row changes, so an
/// assignment that fails leaves every row as it was.
///
/// Every new version stamps one system-time ordinal: the fixed one, or a
/// fresh ordinal. Each old version ends there and stays as history. The
/// rows' R-tree entries and vector nodes move in the rows' batch.
pub(crate) async fn update<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters_bytes: &[u8],
    updates: &[(String, UpdateValue)],
    system_from: SystemStamp<'_>,
) -> Result<QueryResult, LiteError> {
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    let col_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
    let pk_idx = schema
        .columns
        .iter()
        .position(|c| c.primary_key)
        .unwrap_or(0);

    let filters: Vec<ScanFilter> = if filters_bytes.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(filters_bytes).map_err(|e| LiteError::Serialization {
            detail: format!("decode update filters: {e}"),
        })?
    };

    // `(column index, assignment)` per SET entry. A literal decodes here.
    let mut assignments: Vec<(usize, Assigned<'_>)> = Vec::with_capacity(updates.len());
    for (field, update) in updates {
        let Some(col_idx) = col_names.iter().position(|n| n == field) else {
            continue;
        };
        let assigned = match update {
            UpdateValue::Literal(bytes) => {
                Assigned::Literal(nodedb_types::value_from_msgpack(bytes).map_err(|e| {
                    LiteError::Serialization {
                        detail: format!("decode update value for field '{field}': {e}"),
                    }
                })?)
            }
            UpdateValue::Expr(expr) => Assigned::Expr(expr),
        };
        assignments.push((col_idx, assigned));
    }

    let all_rows = engine.columnar.list_rows(collection).await?;
    let crs = engine.crs_context();

    let mut pending: Vec<Replacement> = Vec::new();
    for row in all_rows {
        let doc = row_to_object(&col_names, &row);
        if !ScanFilter::all_match_value(&filters, &doc, &crs)? {
            continue;
        }
        let key = row.get(pk_idx).cloned().unwrap_or(Value::Null);
        let mut values = row.clone();
        for (col_idx, assigned) in &assignments {
            let value = match assigned {
                Assigned::Literal(value) => value.clone(),
                Assigned::Expr(expr) => expr.eval(&doc, &crs)?,
            };
            if let Some(slot) = values.get_mut(*col_idx) {
                *slot = value;
            }
        }
        pending.push(Replacement {
            prior: row,
            key,
            values,
        });
    }

    let stamp = system_from.one();
    let written = replace_rows(engine, permit, collection, pending, stamp).await?;
    index_columnar_rows(
        engine,
        collection,
        written.iter().map(Vec::as_slice),
        TextStamp::transient(stamp),
    )?;
    let affected = written.len() as u64;

    Ok(QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: affected,
        command: Some("UPDATE".into()),
    })
}

/// The refusal of a backup-restore re-issue. Only Origin's backup restore
/// builds one, and Lite does not run it.
fn restore_refused(collection: &str) -> LiteError {
    LiteError::Unsupported {
        detail: format!(
            "columnar INSERT on '{collection}': a RESTORE re-issue of backed-up row \
             versions comes only from Origin's backup restore, which Lite does not run"
        ),
    }
}

/// The value one columnar UPDATE assignment writes.
enum Assigned<'a> {
    Literal(Value),
    Expr(&'a nodedb_query::expr::SqlExpr),
}

/// Delete rows matching filter predicates.
///
/// Every removed row ends at one system-time ordinal: the fixed one, or a
/// fresh ordinal. It stays as history until a purge removes it. Its R-tree
/// entries, vector nodes and text entries leave with it.
pub(crate) async fn delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters_bytes: &[u8],
    system_from: SystemStamp<'_>,
) -> Result<QueryResult, LiteError> {
    let schema = engine
        .columnar
        .schema(collection)?
        .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;

    let col_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();

    let filters: Vec<ScanFilter> = if filters_bytes.is_empty() {
        Vec::new()
    } else {
        zerompk::from_msgpack(filters_bytes).map_err(|e| LiteError::Serialization {
            detail: format!("decode delete filters: {e}"),
        })?
    };

    let all_rows = engine.columnar.list_rows(collection).await?;
    let crs = engine.crs_context();

    let mut keys: Vec<Value> = Vec::new();
    for row in all_rows {
        let doc = row_to_object(&col_names, &row);
        let matches = filters.is_empty() || ScanFilter::all_match_value(&filters, &doc, &crs)?;
        if matches {
            keys.push(row_key(&schema.columns, &row));
        }
    }

    let stamp = system_from.one();
    let removed = delete_rows(engine, permit, collection, &keys, stamp).await?;
    let affected = removed as u64;

    Ok(QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected: affected,
        command: Some("DELETE".into()),
    })
}

#[cfg(test)]
#[path = "mutation_tests.rs"]
mod tests;
