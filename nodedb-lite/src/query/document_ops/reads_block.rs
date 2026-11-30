// SPDX-License-Identifier: Apache-2.0
//! Physical document reads inside a transaction block.
//!
//! A physical read runs with the block of its statement in task-local
//! scope. A collection the block wrote reads the block's candidate rows in
//! place of its published rows, so a read sees the block's own writes.

use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// Every current row of `collection` in the scoped block's view, in the
/// physical read shape: `[id, data]` for a schemaless collection, the
/// schema columns for a strict one. `None` outside a block, and for a
/// collection the block never wrote.
pub(super) async fn scoped_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<QueryResult>, LiteError> {
    let Some(block) = crate::query::txn::scope::scoped_block() else {
        return Ok(None);
    };
    if let Some(schema) = engine.strict.schema(collection) {
        let Some(rows) = block
            .strict_rows(engine.storage.as_ref(), collection)
            .await?
        else {
            return Ok(None);
        };
        return Ok(Some(QueryResult {
            columns: schema.columns.iter().map(|c| c.name.clone()).collect(),
            rows,
            rows_affected: 0,
            command: None,
        }));
    }
    let Some(own_writes) = block.candidate_rows(collection)? else {
        return Ok(None);
    };
    let identity_col =
        crate::query::document_rows::identity_column(&*engine.storage, collection).await?;
    let published = engine
        .crdt
        .lock()
        .map_err(|_| LiteError::LockPoisoned)?
        .scan_documents(collection);
    let rows = own_writes
        .overlay_documents(published)
        .into_iter()
        .map(|(id, document)| {
            Ok(vec![
                Value::String(id),
                Value::Bytes(super::reads::crdt_value_to_msgpack(&document)?),
            ])
        })
        .collect::<Result<Vec<_>, LiteError>>()?;
    Ok(Some(QueryResult {
        columns: crate::query::document_rows::data_columns_for(&identity_col),
        rows,
        rows_affected: 0,
        command: None,
    }))
}

/// The row of `scoped` whose key is `document_id`. A strict collection
/// matches its primary-key column.
pub(super) fn point_of<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    mut scoped: QueryResult,
    document_id: &str,
) -> QueryResult {
    let wanted = engine.strict.schema(collection).and_then(|schema| {
        schema
            .columns
            .iter()
            .position(|column| column.primary_key)
            .map(|index| {
                let pk = crate::query::engine_read::parse_pk_value(
                    document_id,
                    &schema.columns[index].column_type,
                );
                (index, pk)
            })
    });
    scoped.rows.retain(|row| match &wanted {
        Some((index, pk)) => row
            .get(*index)
            .is_some_and(|value| crate::query::value_utils::key_equals(value, pk)),
        None => matches!(row.first(), Some(Value::String(id)) if id == document_id),
    });
    scoped
}
