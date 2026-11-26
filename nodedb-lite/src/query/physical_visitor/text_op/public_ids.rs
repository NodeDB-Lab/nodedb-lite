// SPDX-License-Identifier: Apache-2.0

//! Public row ids of text hits on strict and columnar collections.
//!
//! The text index of a strict or columnar collection keys each row by its
//! exact storage identity, the encoded primary key. A SQL text read answers
//! the row's public id instead: its primary-key cells, as every other read
//! of the row shows them. A schemaless document id is already public.

use std::collections::HashMap;

use nodedb_columnar::VersionCut;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::index_integration::row_id;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

/// The public id of every storage identity a text read can return.
pub(super) struct PublicIds {
    collection: String,
    /// `None` when the collection's ids are already public.
    by_storage_id: Option<HashMap<String, String>>,
}

impl PublicIds {
    /// The ids of `collection` as read at ordinal `at`, or currently when
    /// `at` is `None`. A read at a cut also answers rows removed since, so
    /// it maps every version.
    pub(super) async fn of<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        at: Option<i64>,
    ) -> Result<Self, LiteError> {
        let cut = if at.is_some() {
            VersionCut::All
        } else {
            VersionCut::Current
        };
        let by_storage_id = if let Some(schema) = engine.strict.schema(collection) {
            // Current rows come from the row table. Only a bitemporal
            // collection keeps history, which a read at a cut adds. A current
            // read inside a block that wrote the collection names the
            // block's rows, so a staged hit resolves.
            let staged = match (at, crate::query::txn::scope::scoped_block()) {
                (None, Some(block)) => {
                    block
                        .strict_rows(engine.storage.as_ref(), collection)
                        .await?
                }
                _ => None,
            };
            let mut rows = match staged {
                Some(rows) => rows,
                None => engine.strict.list_rows(collection).await?,
            };
            if at.is_some() && schema.bitemporal {
                rows.extend(
                    engine
                        .strict
                        .rows_at(collection, VersionCut::All, None)
                        .await?,
                );
            }
            let mut ids = HashMap::new();
            for values in rows {
                ids.insert(
                    engine.strict.storage_id_for_row(collection, &values)?,
                    row_id(&schema.columns, &values),
                );
            }
            Some(ids)
        } else if let Some(schema) = engine.columnar.schema(collection)? {
            let mut ids = HashMap::new();
            // A current read inside a block that wrote the collection names
            // the block's rows, so a staged hit resolves.
            let staged = match (at, crate::query::txn::scope::scoped_block()) {
                (None, Some(block)) => {
                    block
                        .columnar_rows(engine.storage.as_ref(), collection)
                        .await?
                }
                _ => None,
            };
            for values in staged.into_iter().flatten() {
                ids.insert(
                    engine.columnar.storage_id_for_row(collection, &values)?,
                    row_id(&schema.columns, &values),
                );
            }
            for version in engine.columnar.scan_versions(collection, cut).await? {
                ids.insert(
                    engine
                        .columnar
                        .storage_id_for_row(collection, &version.values)?,
                    row_id(&schema.columns, &version.values),
                );
            }
            Some(ids)
        } else {
            None
        };
        Ok(Self {
            collection: collection.to_owned(),
            by_storage_id,
        })
    }

    /// The public id of the hit `id`. A hit with no source row is an error.
    pub(super) fn resolve(&self, id: String) -> Result<String, LiteError> {
        let Some(ids) = &self.by_storage_id else {
            return Ok(id);
        };
        ids.get(&id).cloned().ok_or_else(|| LiteError::Corrupted {
            detail: format!(
                "text hit '{id}' in '{}' has no source row; rebuild its text index",
                self.collection
            ),
        })
    }

    /// Rewrite the `id` column of `result` to public ids.
    pub(super) fn publish(&self, mut result: QueryResult) -> Result<QueryResult, LiteError> {
        if self.by_storage_id.is_none() {
            return Ok(result);
        }
        let Some(column) = result.columns.iter().position(|name| name == "id") else {
            return Ok(result);
        };
        for row in &mut result.rows {
            if let Some(Value::String(id)) = row.get_mut(column) {
                *id = self.resolve(std::mem::take(id))?;
            }
        }
        Ok(result)
    }
}
