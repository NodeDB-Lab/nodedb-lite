// SPDX-License-Identifier: Apache-2.0

//! The rows a SQL `UPDATE` or `DELETE` on a document collection targets.
//!
//! The plan's key list names the targets when the WHERE names keys. Any
//! other WHERE, or none, is resolved when the statement runs: every live row
//! is read in its SQL read shape, the WHERE is applied to it, and the
//! matching rows' keys are the targets. KV collections resolve their targets
//! the same way (`visitor::kv_dml`).

use std::collections::BTreeSet;

use nodedb_sql::types::SqlValue;
use nodedb_sql::types::filter::Filter;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;
use crate::query::coerce::sql_value_to_string;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::view::CandidateRows;
use crate::query::visitor::scan_post::filter_mask;
use crate::storage::engine::StorageEngine;

/// Ids of the schemaless documents of `collection` a statement targets: the
/// named keys, or else every document `filters` match.
///
/// Inside a transaction block, `own_writes` holds the rows the block wrote.
/// The WHERE then reads them merged over the published rows.
pub(crate) async fn document_targets<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
    own_writes: Option<&CandidateRows>,
) -> Result<Vec<String>, LiteError> {
    if !target_keys.is_empty() {
        // `<key> = NULL` is unknown for every row, so a NULL key names none.
        return Ok(target_keys
            .iter()
            .filter(|key| !matches!(key, SqlValue::Null))
            .map(sql_value_to_string)
            .collect());
    }
    let identity_column =
        crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
    let published = engine
        .crdt
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .scan_documents(collection);
    let documents = match own_writes {
        Some(rows) => rows.overlay_documents(published),
        None => published,
    };
    let docs: Vec<(String, std::collections::HashMap<String, Value>)> = documents
        .into_iter()
        .map(|(id, value)| {
            let mut doc = loro_value_to_document(&id, &value)?;
            doc.fields
                .entry(identity_column.clone())
                .or_insert_with(|| Value::String(id.clone()));
            Ok((id, doc.fields))
        })
        .collect::<Result<_, LiteError>>()?;
    // One result shaped as the documents' SQL read: a column per field any
    // document holds, NULL where a document lacks it.
    let columns: Vec<String> = docs
        .iter()
        .flat_map(|(_, fields)| fields.keys().cloned())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let rows: Vec<Vec<Value>> = docs
        .iter()
        .map(|(_, fields)| {
            columns
                .iter()
                .map(|c| fields.get(c).cloned().unwrap_or(Value::Null))
                .collect()
        })
        .collect();
    let keep = filter_mask(
        &QueryResult {
            columns,
            rows,
            rows_affected: 0,
            command: None,
        },
        filters,
        &engine.crs_context(),
    )?;
    Ok(docs
        .into_iter()
        .zip(keep)
        .filter_map(|((id, _), keep)| keep.then_some(id))
        .collect())
}

/// Primary keys of the strict rows of `collection` a statement targets: the
/// named keys, or else every row `filters` match.
pub(crate) async fn strict_targets<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    filters: &[Filter],
    named_keys: Vec<Value>,
) -> Result<Vec<crate::engine::strict::key::StrictKey>, LiteError> {
    strict_targets_in(engine, collection, filters, named_keys, None).await
}

/// [`strict_targets`] over `staged`, the current rows of a block that wrote
/// `collection`. `None` reads the published rows.
pub(crate) async fn strict_targets_in<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    filters: &[Filter],
    named_keys: Vec<Value>,
    staged: Option<Vec<Vec<Value>>>,
) -> Result<Vec<crate::engine::strict::key::StrictKey>, LiteError> {
    let Some(schema) = engine.strict.schema(collection) else {
        return Err(LiteError::collection_not_found("strict", collection));
    };
    let composite = schema
        .columns
        .iter()
        .filter(|column| column.primary_key)
        .count()
        > 1;
    if !named_keys.is_empty()
        && (!composite || named_keys.iter().all(|key| matches!(key, Value::Array(_))))
    {
        return named_keys
            .iter()
            .map(|value| engine.strict.key_from_value(collection, value))
            .collect();
    }
    let rows = match staged {
        Some(rows) => rows,
        None => engine.strict.list_rows(collection).await?,
    };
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
    rows.into_iter()
        .zip(keep)
        .filter_map(|(row, keep)| keep.then_some(row))
        .map(|row| engine.strict.key_from_row(collection, &row))
        .collect::<Result<Vec<_>, _>>()
}
