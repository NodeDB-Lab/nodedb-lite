// SPDX-License-Identifier: Apache-2.0
//! Declared vector-primary reads share statement row materialization.

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::vector_direct::metadata::RowMetadata;
use crate::storage::engine::StorageEngine;
use nodedb_types::{Value, result::QueryResult};
use std::collections::{BTreeMap, BTreeSet, HashMap};

pub(crate) async fn declared<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<bool, LiteError> {
    Ok(RowMetadata::read(engine, collection, "")
        .await?
        .primary
        .is_some())
}

pub(crate) async fn read<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    id: Option<&str>,
) -> Result<Option<QueryResult>, LiteError> {
    let witness = engine.fts_state.commits.read_witness()?;
    let metadata = RowMetadata::read(engine, collection, "").await?;
    let Some(primary) = &metadata.primary else {
        return Ok(None);
    };
    let field = &primary.vector_field;
    let payloads = {
        let native = engine.crdt.lock_or_recover();
        match id {
            Some(id) => native
                .read_document(collection, id)
                .map(|row| vec![(id.to_owned(), row)])
                .unwrap_or_default(),
            None => native
                .list_ids(collection)
                .into_iter()
                .filter_map(|id| native.read_document(collection, &id).map(|row| (id, row)))
                .collect(),
        }
    };
    let key = crate::engine::vector::VectorIndexKey::new(collection, field);
    let mut vectors: BTreeMap<_, _> =
        crate::engine::vector::durable::load_collection(&*engine.storage, &key)
            .await?
            .into_iter()
            .collect();
    // A read inside a block sees the block's own rows and vectors.
    let mut payloads = payloads;
    if let Some(block) = crate::query::txn::scope::scoped_block() {
        overlay_block(
            engine,
            &block,
            collection,
            &key,
            id,
            &mut payloads,
            &mut vectors,
        )?;
    }
    let mut rows = Vec::with_capacity(payloads.len());
    let mut additional = BTreeSet::new();
    for (id, payload) in payloads {
        let vector = vectors.get(&id).ok_or_else(|| LiteError::Corrupted {
            detail: format!("vector-primary row '{collection}/{id}' has no durable embedding"),
        })?;
        let Value::Object(fields) = metadata.public_row(&id, &payload, field, vector)? else {
            return Err(LiteError::Corrupted {
                detail: format!("vector-primary row '{collection}/{id}' is not an object"),
            });
        };
        additional.extend(fields.keys().cloned());
        rows.push(fields);
    }
    let mut columns = metadata.columns;
    let mut seen: BTreeSet<_> = columns.iter().cloned().collect();
    for column in additional {
        if seen.insert(column.clone()) {
            columns.push(column);
        }
    }
    engine.fts_state.commits.check_witness(witness)?;
    Ok(Some(ordered_result(columns, rows)))
}

/// `payloads` and `vectors` with the writes of `block` merged over them.
/// `id` limits the payloads to one row, as a point read does.
fn overlay_block<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    block: &crate::query::txn::block::TxnBlock,
    collection: &str,
    key: &crate::engine::vector::VectorIndexKey,
    id: Option<&str>,
    payloads: &mut Vec<(String, loro::LoroValue)>,
    vectors: &mut BTreeMap<String, Vec<f32>>,
) -> Result<(), LiteError> {
    let staged_rows = block
        .state()?
        .history
        .as_ref()
        .and_then(|history| history.candidate_rows(collection));
    if let Some(staged_rows) = staged_rows {
        let mut merged: BTreeMap<String, loro::LoroValue> = payloads.drain(..).collect();
        for (row_id, row) in staged_rows {
            if id.is_some_and(|wanted| wanted != row_id) {
                continue;
            }
            match row {
                Some(row) => {
                    merged.insert(row_id, row);
                }
                None => {
                    merged.remove(&row_id);
                }
            }
        }
        payloads.extend(merged);
    }
    if let Some(finals) = crate::query::txn::vector::staged_vectors(engine, Some(block), key)? {
        for (row_id, vector) in finals {
            match vector {
                Some(vector) => {
                    vectors.insert(row_id, vector);
                }
                None => {
                    vectors.remove(&row_id);
                }
            }
        }
    }
    Ok(())
}

/// The rows of `rows`, each laid out in `columns` order.
fn ordered_result(columns: Vec<String>, rows: Vec<HashMap<String, Value>>) -> QueryResult {
    QueryResult {
        rows: rows
            .into_iter()
            .map(|mut fields| {
                columns
                    .iter()
                    .map(|column| fields.remove(column).unwrap_or(Value::Null))
                    .collect()
            })
            .collect(),
        columns,
        rows_affected: 0,
        command: None,
    }
}
