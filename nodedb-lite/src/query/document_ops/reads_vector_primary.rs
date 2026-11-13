// SPDX-License-Identifier: Apache-2.0
//! Declared vector-primary reads share statement row materialization.

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::query::physical_visitor::vector_direct::metadata::RowMetadata;
use crate::storage::engine::StorageEngine;
use nodedb_types::{Value, result::QueryResult};
use std::collections::{BTreeMap, BTreeSet};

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
    let vectors: BTreeMap<_, _> =
        crate::engine::vector::durable::load_collection(&*engine.storage, &key)
            .await?
            .into_iter()
            .collect();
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
    Ok(Some(QueryResult {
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
    }))
}
