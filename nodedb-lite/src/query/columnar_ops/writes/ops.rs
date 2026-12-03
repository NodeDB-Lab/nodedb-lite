// SPDX-License-Identifier: Apache-2.0
//! Columnar write operations of a physical plan: insert (by intent),
//! update, delete.
//!
//! Each operation writes through [`ColumnarWrite`], as a SQL write does.
//! Outside a transaction block the operation commits its own candidate.
//! Inside one it stages into the block's candidate, and the block's COMMIT
//! publishes it. The rows' R-tree entries, vector nodes, text and sparse
//! entries derive from the row effects the candidate records.

use std::collections::HashMap;

use nodedb_physical::physical_plan::columnar::ColumnarInsertIntent;
use nodedb_physical::physical_plan::document::types::UpdateValue;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::fts::ordinal_admission::SystemStamp;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::columnar::ColumnarWrite;
use crate::storage::engine::StorageEngine;

use super::super::reads::row_to_object;
use super::derived::observed_priors;
use super::payload::decode_payload;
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
/// Returns the `QueryResult` together with the column-ordered rows the
/// write stored.
///
/// Outside a block the rows, their outbound entries and every entry they
/// derive commit in one batch under `permit`. Inside a block they stage
/// into the block's candidate.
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
    if matches!(intent, ColumnarInsertIntent::Restore) {
        return Err(restore_refused(collection));
    }
    crate::nodedb::check_write_pressure(
        &engine.governor,
        &[nodedb_mem::EngineId::Columnar],
        "INSERT",
    )?;
    let mut write = ColumnarWrite::begin(engine, permit, collection).await?;
    let first_stamp = system_from.first_of(rows.len());
    let mark = write.mark();
    let prepared = write.prepared();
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
    // The rows' R-tree entries and vector nodes commit in the rows' batch.
    write
        .stage_effects(engine, collection, mark, &priors)
        .await?;
    let affected = inserted_rows.len() as u64;
    write
        .finish(
            engine,
            permit,
            collection,
            &inserted_rows,
            !inserted_rows.is_empty(),
        )
        .await?;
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
/// fresh ordinal. Each old version ends there and stays as history. A row
/// whose one-column key the update changes moves to the new key. The rows'
/// R-tree entries and vector nodes move in the rows' batch, or in the
/// block's candidate inside a block.
pub(crate) async fn update<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters_bytes: &[u8],
    updates: &[(String, UpdateValue)],
    system_from: SystemStamp<'_>,
) -> Result<QueryResult, LiteError> {
    let filters = decode_filters(filters_bytes, "update")?;
    crate::nodedb::check_write_pressure(
        &engine.governor,
        &[nodedb_mem::EngineId::Columnar],
        "UPDATE",
    )?;
    let mut write = ColumnarWrite::begin(engine, permit, collection).await?;
    let col_names: Vec<String> = write
        .schema()
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();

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

    let prepared = write.prepared();
    prepared.check_mutable(collection, "UPDATE")?;
    let current = prepared
        .current_rows(engine.storage.as_ref(), collection)
        .await?;
    let crs = engine.crs_context();

    let mut pending: Vec<(Vec<Value>, Vec<Value>)> = Vec::new();
    for row in current {
        let doc = row_to_object(&col_names, &row);
        if !ScanFilter::all_match_value(&filters, &doc, &crs)? {
            continue;
        }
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
        pending.push((row, values));
    }

    // Each row moves its entries from its own image. A row that moves to
    // another key ends the row that key bound, so that image is a prior too.
    let moved: Vec<Vec<Value>> = pending.iter().map(|(_, values)| values.clone()).collect();
    let mut priors = prepared
        .current_images(engine.storage.as_ref(), collection, &moved)
        .await?;
    for (prior, _) in &pending {
        priors.insert(
            prepared.storage_id_for_row(collection, prior)?,
            prior.clone(),
        );
    }
    let mark = prepared.effects().len();
    let mut written = Vec::with_capacity(pending.len());
    // An update that matches no row draws no ordinal.
    if !pending.is_empty() {
        let stamp = system_from.one();
        for (prior, values) in pending {
            written.push(prepared.update_row(collection, &prior, values, stamp)?);
        }
    }
    write
        .stage_effects(engine, collection, mark, &priors)
        .await?;
    let affected = written.len() as u64;
    write
        .finish(engine, permit, collection, &written, !written.is_empty())
        .await?;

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

/// The scan filters of a physical `statement`. Empty bytes match every row.
fn decode_filters(bytes: &[u8], statement: &str) -> Result<Vec<ScanFilter>, LiteError> {
    if bytes.is_empty() {
        return Ok(Vec::new());
    }
    zerompk::from_msgpack(bytes).map_err(|e| LiteError::Serialization {
        detail: format!("decode {statement} filters: {e}"),
    })
}

/// Delete rows matching filter predicates.
///
/// Every removed row ends at one system-time ordinal: the fixed one, or a
/// fresh ordinal. It stays as history until a purge removes it. Its R-tree
/// entries, vector nodes and text entries leave with it, in the rows' batch
/// or in the block's candidate inside a block.
pub(crate) async fn delete<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &TextMutationPermit,
    collection: &str,
    filters_bytes: &[u8],
    system_from: SystemStamp<'_>,
) -> Result<QueryResult, LiteError> {
    let filters = decode_filters(filters_bytes, "delete")?;
    let mut write = ColumnarWrite::begin(engine, permit, collection).await?;
    let col_names: Vec<String> = write
        .schema()
        .columns
        .iter()
        .map(|c| c.name.clone())
        .collect();
    let prepared = write.prepared();
    prepared.check_mutable(collection, "DELETE")?;
    let current = prepared
        .current_rows(engine.storage.as_ref(), collection)
        .await?;
    let crs = engine.crs_context();

    let mut removed: Vec<Vec<Value>> = Vec::new();
    for row in current {
        let doc = row_to_object(&col_names, &row);
        if filters.is_empty() || ScanFilter::all_match_value(&filters, &doc, &crs)? {
            removed.push(row);
        }
    }

    let priors = removed
        .iter()
        .map(|row| Ok((prepared.storage_id_for_row(collection, row)?, row.clone())))
        .collect::<Result<HashMap<_, _>, LiteError>>()?;
    let mark = prepared.effects().len();
    // A delete that ends no row draws no ordinal.
    if !removed.is_empty() {
        let stamp = system_from.one();
        for row in &removed {
            prepared.delete_row(collection, row, stamp)?;
        }
    }
    write
        .stage_effects(engine, collection, mark, &priors)
        .await?;
    let affected = removed.len() as u64;
    write
        .finish(engine, permit, collection, &[], !removed.is_empty())
        .await?;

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
