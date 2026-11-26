// SPDX-License-Identifier: Apache-2.0

//! A block's own document writes, as its text and hybrid searches see them.
//!
//! The text indexes change only after the block's batch commits. A text
//! search inside the block over a collection the block wrote reads each
//! index through a staged view:
//! - every row the block wrote hides its indexed version;
//! - every staged row that holds text in the index competes from its
//!   analyzed tokens, so an updated row matches its new text only;
//! - a staged row scores against the live index's corpus statistics.
//!
//! Schemaless, strict and columnar-family candidates all stage text. A
//! truncate of a columnar-family collection hides every indexed row.

use std::collections::{BTreeMap, HashMap};

use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::nodedb::convert::loro_value_to_document;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::block::{StagedColumnar, TxnBlock};
use super::truncate::marker::Overlays;

/// The final fields of each row a block wrote. `None` names a deleted row.
pub(crate) type StagedDocuments = crate::engine::fts::manager::BlockDocuments;

/// The final fields of each row of `collection` that `txn` wrote, from its
/// schemaless, strict and columnar-family candidates. `None` outside a
/// block, and for a collection the block never wrote.
pub(crate) async fn staged_documents<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    txn: Option<&TxnBlock>,
    collection: &str,
) -> Result<Option<StagedDocuments>, LiteError> {
    let Some(block) = txn else {
        return Ok(None);
    };
    let state = block.state()?;
    let mut staged: Option<StagedDocuments> = None;
    // A truncate that cleared the text overlays hides every indexed row.
    if state
        .truncates
        .get(collection)
        .is_some_and(|marker| marker.overlays == Overlays::SpatialAndText)
    {
        let held = engine
            .fts_state
            .manager
            .lock_or_recover()
            .held_documents(collection)?;
        let documents = staged.get_or_insert_with(BTreeMap::new);
        documents.extend(held.into_iter().map(|id| (id, None)));
    }
    if let Some(rows) = state
        .history
        .as_ref()
        .and_then(|history| history.candidate_rows(collection))
    {
        let documents = staged.get_or_insert_with(BTreeMap::new);
        for (id, row) in rows {
            let fields = row
                .map(|row| loro_value_to_document(&id, &row).map(|document| document.fields))
                .transpose()?;
            documents.insert(id, fields);
        }
    }
    if let Some(candidate) = state.strict.get(collection) {
        let documents = staged.get_or_insert_with(BTreeMap::new);
        for (id, row) in crate::query::document_ops::unit::staged_row_images(engine, candidate) {
            let fields = match row {
                Some(Value::Object(fields)) => Some(fields),
                Some(_) | None => None,
            };
            documents.insert(id, fields);
        }
    }
    if let Some(columnar) = state.columnar.get(collection) {
        let rows = columnar_documents(engine, collection, columnar).await?;
        staged.get_or_insert_with(BTreeMap::new).extend(rows);
    }
    Ok(staged)
}

/// The final public fields of each row a columnar-family candidate changed,
/// keyed by the text index's document id. The hidden key column of a
/// timeseries collection stays out, as the index never holds it.
async fn columnar_documents<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    columnar: &StagedColumnar,
) -> Result<StagedDocuments, LiteError> {
    let schema = columnar.prepared.schema();
    let descriptor =
        crate::nodedb::collection::identity::load_descriptor(engine.storage.as_ref(), collection)
            .await?;
    let private = descriptor.as_ref().and_then(|descriptor| {
        crate::nodedb::collection::identity::private_storage_index(descriptor, schema)
    });
    let mut documents = BTreeMap::new();
    for effect in columnar.prepared.effects() {
        let id = crate::engine::columnar::store::storage_id_for_encoded_key(&effect.encoded_key);
        let fields = effect.values.as_ref().map(|values| {
            schema
                .columns
                .iter()
                .zip(values)
                .enumerate()
                .filter(|(index, _)| Some(*index) != private)
                .map(|(_, (column, value))| (column.name.clone(), value.clone()))
                .collect::<HashMap<String, Value>>()
        });
        documents.insert(id, fields);
    }
    Ok(documents)
}

/// The final fields of each row of `collection` that `txn` wrote and kept.
/// Empty outside a block.
pub(crate) async fn staged_fields<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    txn: Option<&TxnBlock>,
    collection: &str,
) -> Result<HashMap<String, HashMap<String, Value>>, LiteError> {
    Ok(staged_documents(engine, txn, collection)
        .await?
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(id, fields)| fields.map(|fields| (id, fields)))
        .collect())
}
