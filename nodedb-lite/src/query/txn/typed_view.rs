// SPDX-License-Identifier: Apache-2.0

//! A block's own strict, columnar-family and KV writes, as its reads see them.
//!
//! A block keeps a whole-collection candidate for each such collection it
//! wrote. A current read of that collection inside the block reads the
//! candidate's rows in place of the published rows.

use nodedb_sql::types::EngineType;
use nodedb_sql::types::SqlValue;
use nodedb_types::result::QueryResult;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::block::TxnBlock;

/// The current rows of `collection` with the block's writes merged, shaped
/// as a current scan of `engine_type` returns them.
///
/// `None` outside a block, for an engine the block stages no candidate for,
/// and for a collection the block never wrote.
pub(crate) async fn staged_scan<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    txn: Option<&TxnBlock>,
    collection: &str,
    engine_type: EngineType,
) -> Result<Option<QueryResult>, LiteError> {
    let Some(block) = txn else {
        return Ok(None);
    };
    match engine_type {
        EngineType::DocumentStrict => {
            let Some(rows) = block
                .strict_rows(engine.storage.as_ref(), collection)
                .await?
            else {
                return Ok(None);
            };
            let schema = engine
                .strict
                .schema(collection)
                .ok_or_else(|| LiteError::collection_not_found("strict", collection))?;
            Ok(Some(QueryResult {
                columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
                rows,
                rows_affected: 0,
                command: None,
            }))
        }
        #[cfg(feature = "columnar")]
        EngineType::Columnar | EngineType::Timeseries | EngineType::Spatial => {
            let Some(rows) = block
                .columnar_rows(engine.storage.as_ref(), collection)
                .await?
            else {
                return Ok(None);
            };
            let schema = engine
                .columnar
                .schema(collection)?
                .ok_or_else(|| LiteError::collection_not_found("columnar", collection))?;
            crate::query::columnar_projection::public_storage_rows(
                engine.storage.as_ref(),
                collection,
                &schema,
                QueryResult {
                    columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
                    rows,
                    rows_affected: 0,
                    command: None,
                },
            )
            .await
            .map(Some)
        }
        #[cfg(not(feature = "columnar"))]
        EngineType::Columnar | EngineType::Timeseries | EngineType::Spatial => Ok(None),
        // The block's statements run with the block in scope, so the KV
        // read merges the staged entries itself. A scan of a written
        // collection reads them in place of the published secondary index.
        EngineType::KeyValue => match block.kv_staged(collection)? {
            Some(_) => crate::query::kv_ops::sql_read::kv_select_all(engine, collection)
                .await
                .map(Some),
            None => Ok(None),
        },
        EngineType::DocumentSchemaless
        | EngineType::Array
        | EngineType::ContinuousAggregate
        | EngineType::StreamingMaterializedView => Ok(None),
    }
}

/// The point read of the row whose `key_column` equals `key`, over the
/// block's candidate of `collection`. `None` when [`staged_scan`] is `None`.
pub(crate) async fn staged_point<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    txn: Option<&TxnBlock>,
    collection: &str,
    engine_type: EngineType,
    key_column: &str,
    key: &SqlValue,
) -> Result<Option<QueryResult>, LiteError> {
    // A KV point get reads the staged entry of its key itself.
    if engine_type == EngineType::KeyValue {
        return Ok(None);
    }
    let Some(block) = txn else {
        return Ok(None);
    };
    if engine_type == EngineType::DocumentStrict
        && let Some(schema) = engine.strict.schema(collection)
    {
        let pk_cols: Vec<_> = schema
            .columns
            .iter()
            .filter(|column| column.primary_key)
            .collect();
        if pk_cols.len() == 1 && pk_cols[0].name == key_column {
            let wanted = crate::query::coerce::coerce_sql_value(key, &pk_cols[0].column_type)?;
            let columns = || schema.columns.iter().map(|c| c.name.clone()).collect();
            if matches!(wanted, nodedb_types::Value::Null) {
                return Ok(Some(QueryResult {
                    columns: columns(),
                    rows: Vec::new(),
                    rows_affected: 0,
                    command: None,
                }));
            }
            if let Ok(pk) = engine.strict.key_from_value(collection, &wanted) {
                return match block
                    .strict_point_row(engine.storage.as_ref(), collection, &pk)
                    .await?
                {
                    None => Ok(None),
                    Some(row) => Ok(Some(QueryResult {
                        columns: columns(),
                        rows: row.into_iter().collect(),
                        rows_affected: 0,
                        command: None,
                    })),
                };
            }
        }
    }
    let Some(mut result) = staged_scan(engine, txn, collection, engine_type).await? else {
        return Ok(None);
    };
    let column = result
        .columns
        .iter()
        .position(|column| column == key_column)
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!("collection '{collection}' has no key column '{key_column}'"),
        })?;
    let declared = match engine_type {
        EngineType::DocumentStrict => engine
            .strict
            .schema(collection)
            .map(|schema| schema.columns),
        #[cfg(feature = "columnar")]
        _ => engine
            .columnar
            .schema(collection)?
            .map(|schema| schema.columns),
        #[cfg(not(feature = "columnar"))]
        _ => None,
    }
    .and_then(|columns| {
        columns
            .into_iter()
            .find(|declared| declared.name == key_column)
            .map(|declared| declared.column_type)
    });
    let wanted = match declared {
        Some(column_type) => crate::query::coerce::coerce_sql_value(key, &column_type)?,
        None => crate::query::filter_convert::sql_value_to_value(key)?,
    };
    result.rows.retain(|row| {
        row.get(column)
            .is_some_and(|value| crate::query::value_utils::key_equals(value, &wanted))
    });
    Ok(Some(result))
}
