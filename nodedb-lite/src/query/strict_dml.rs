//! Strict-engine DML dispatch for the Lite query layer.
//!
//! Strict SQL mutations retain complete typed keys and prepare one source unit.
//! Defaults, coercion, generated cells, derived indexes, and RETURNING share that unit.

use nodedb_sql::types::filter::Filter;
use nodedb_sql::types::{SqlExpr, SqlValue};
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::assignments::convert_typed_assignments;
use crate::query::dml_targets::strict_targets;
use crate::query::document_ops::unit::{
    DocumentMutation, DocumentTarget, DocumentWriteOptions, execute_coordinated,
};
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Insert rows into a strict collection.
///
/// Each `row` is a list of `(column_name, SqlValue)` pairs. Values are
/// coerced to match the schema column type.
pub async fn insert_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    insert_strict_coordinated(engine, None, collection, rows, if_absent).await
}

pub(crate) async fn insert_strict_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return insert_strict_admitted(engine, permit, collection, rows, if_absent).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = insert_strict_admitted(engine, guard.permit(), collection, rows, if_absent).await;
    guard.finish(result)
}

pub(crate) async fn insert_strict_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    rows: &[Vec<(String, SqlValue)>],
    if_absent: bool,
) -> Result<QueryResult, LiteError> {
    let mut mutations = Vec::with_capacity(rows.len());
    for pairs in rows {
        let fields = pairs
            .iter()
            .map(|(name, value)| {
                super::coerce::sql_value_to_value(value).map(|value| (name.clone(), value))
            })
            .collect::<Result<std::collections::HashMap<_, _>, _>>()?;
        let body = zerompk::to_msgpack_vec(&Value::Object(fields)).map_err(|error| {
            LiteError::Serialization {
                detail: format!("encode strict INSERT row: {error}"),
            }
        })?;
        mutations.push(DocumentMutation::Insert {
            id: DocumentTarget::Row,
            body,
            if_absent,
            valid_time: Default::default(),
        });
    }
    execute_coordinated(
        engine,
        Some(permit),
        collection,
        mutations,
        DocumentWriteOptions::local("INSERT"),
    )
    .await
}

/// Update the rows of a strict collection the WHERE targets: the named
/// primary keys, or else every row the WHERE matches.
pub async fn update_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    assignments: &[(String, SqlExpr)],
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    update_strict_coordinated(engine, None, collection, assignments, filters, target_keys).await
}

pub(crate) async fn update_strict_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    assignments: &[(String, SqlExpr)],
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return update_strict_admitted(
            engine,
            permit,
            collection,
            assignments,
            filters,
            target_keys,
        )
        .await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result = update_strict_admitted(
        engine,
        guard.permit(),
        collection,
        assignments,
        filters,
        target_keys,
    )
    .await;
    guard.finish(result)
}

pub(crate) async fn update_strict_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    assignments: &[(String, SqlExpr)],
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    let schema = engine
        .strict
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
    let updates = convert_typed_assignments(assignments, &schema.columns)?;
    crate::query::generated_columns::refuse_strict_assigned_generated(
        collection,
        &schema,
        updates.iter().map(|(name, _)| name.as_str()),
    )?;
    let named = named_keys(&schema, target_keys)?;
    let keys = strict_targets(engine, collection, filters, named).await?;
    let mutations = keys
        .into_iter()
        .map(|key| DocumentMutation::Update {
            id: DocumentTarget::StrictKey(key),
            updates: updates.clone(),
            valid_time: Default::default(),
        })
        .collect();
    execute_coordinated(
        engine,
        Some(permit),
        collection,
        mutations,
        DocumentWriteOptions::local("UPDATE"),
    )
    .await
}

/// Delete the rows of a strict collection the WHERE targets: the named
/// primary keys, or else every row the WHERE matches.
pub async fn delete_strict<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    delete_strict_coordinated(engine, None, collection, filters, target_keys).await
}

pub(crate) async fn delete_strict_coordinated<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: Option<&crate::engine::fts::coordinator::TextMutationPermit>,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    if let Some(permit) = permit {
        return delete_strict_admitted(engine, permit, collection, filters, target_keys).await;
    }
    let guard = engine.fts_state.admit_mutation().await?;
    let result =
        delete_strict_admitted(engine, guard.permit(), collection, filters, target_keys).await;
    guard.finish(result)
}

pub(crate) async fn delete_strict_admitted<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    permit: &crate::engine::fts::coordinator::TextMutationPermit,
    collection: &str,
    filters: &[Filter],
    target_keys: &[SqlValue],
) -> Result<QueryResult, LiteError> {
    let schema = engine
        .strict
        .schema(collection)
        .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
    let named = named_keys(&schema, target_keys)?;
    let keys = strict_targets(engine, collection, filters, named).await?;
    let mutations = keys
        .into_iter()
        .map(|key| DocumentMutation::Delete {
            id: DocumentTarget::StrictKey(key),
        })
        .collect();
    execute_coordinated(
        engine,
        Some(permit),
        collection,
        mutations,
        DocumentWriteOptions::local("DELETE"),
    )
    .await
}

fn named_keys(
    schema: &nodedb_types::columnar::StrictSchema,
    keys: &[SqlValue],
) -> Result<Vec<Value>, LiteError> {
    let columns: Vec<_> = schema
        .columns
        .iter()
        .filter(|column| column.primary_key)
        .collect();
    let [column] = columns.as_slice() else {
        // The planner's scalar key optimization does not retain composite key cells.
        // The complete WHERE still selects the rows through strict_targets.
        return Ok(Vec::new());
    };
    // `key = NULL` is unknown for every row, so a NULL key names none. With
    // no named key left, the WHERE selects the rows and matches none.
    keys.iter()
        .filter(|key| !matches!(key, SqlValue::Null))
        .map(|key| super::coerce::coerce_sql_value(key, &column.column_type))
        .collect()
}
