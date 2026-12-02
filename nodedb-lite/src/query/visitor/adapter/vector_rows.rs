// SPDX-License-Identifier: Apache-2.0

//! The rows a SQL vector search judges and names its hits by.
//!
//! A strict or columnar collection keys each vector by the row's encoded
//! primary key. A SQL vector search answers the row's public id instead:
//! its primary-key cell, as Origin's hit carries the row body. The WHERE
//! clause judges each hit by the row's fields. A schemaless document id is
//! already public, and its hit carries the document's fields.

use std::collections::HashMap;

use nodedb_types::columnar::ColumnDef;
use nodedb_types::result::SearchResult;
use nodedb_types::value::Value;

use crate::engine::index_integration::pk_row_id;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::filter_convert::LiteFilter;
use crate::storage::engine::StorageEngine;

/// One row's fields, by column name.
pub(super) type Fields = HashMap<String, Value>;

/// The published rows of the searched collection.
pub(super) struct SearchRows {
    collection: String,
    /// The primary-key columns of a strict or columnar collection, in
    /// schema order. `None` for a schemaless collection.
    key_columns: Option<Vec<String>>,
    /// The fields of each strict or columnar row, by its index id.
    published: HashMap<String, Fields>,
}

impl SearchRows {
    /// The rows of `collection`. `current` reads its published rows. A
    /// search at a cut reads each hit's body there instead.
    pub(super) async fn of<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        current: bool,
    ) -> Result<Self, LiteError> {
        let mut published = HashMap::new();
        let key_columns = if let Some(schema) = engine.strict.schema(collection) {
            if current {
                for values in engine.strict.list_rows(collection).await? {
                    let id = engine.strict.storage_id_for_row(collection, &values)?;
                    published.insert(id, fields(&schema.columns, values));
                }
            }
            Some(keys(&schema.columns))
        } else if let Some(schema) = engine.columnar.schema(collection)? {
            if current {
                for values in engine.columnar.list_rows(collection).await? {
                    let id = engine.columnar.storage_id_for_row(collection, &values)?;
                    published.insert(id, fields(&schema.columns, values));
                }
            }
            Some(keys(&schema.columns))
        } else {
            None
        };
        Ok(Self {
            collection: collection.to_owned(),
            key_columns,
            published,
        })
    }

    /// Whether hit ids are encoded keys, so a hit reads its fields here.
    pub(super) fn keyed(&self) -> bool {
        self.key_columns.is_some()
    }

    /// The fields of live hit `hit`: its published row, else the fields
    /// the hit carries.
    pub(super) fn live_fields<'h>(&'h self, hit: &'h SearchResult) -> Option<&'h Fields> {
        if self.keyed() {
            self.published.get(&hit.id)
        } else {
            Some(&hit.metadata)
        }
    }

    /// The public id of the row `id` with fields `row`.
    ///
    /// A single-column primary key answers its cell. A composite key
    /// answers its cells joined by `:`. A keyed hit with no row is an error.
    pub(super) fn public_id(&self, id: String, row: Option<&Fields>) -> Result<Value, LiteError> {
        let Some(columns) = &self.key_columns else {
            return Ok(Value::String(id));
        };
        let row = row.ok_or_else(|| LiteError::Corrupted {
            detail: format!(
                "vector hit '{id}' in '{}' has no source row; rebuild its vector index",
                self.collection
            ),
        })?;
        let cells: Vec<Value> = columns
            .iter()
            .map(|column| row.get(column).cloned().unwrap_or(Value::Null))
            .collect();
        match cells.as_slice() {
            [cell] => Ok(cell.clone()),
            _ => Ok(Value::String(
                cells.iter().map(pk_row_id).collect::<Vec<_>>().join(":"),
            )),
        }
    }
}

/// Whether the row `row` satisfies `filter`. An absent row never does.
pub(super) fn admits<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    filter: &LiteFilter,
    row: Option<&Fields>,
) -> Result<bool, LiteError> {
    if filter.is_empty() {
        return Ok(true);
    }
    let Some(row) = row else {
        return Ok(false);
    };
    if let Some(meta) = &filter.meta
        && !crate::engine::vector::search::fields_match(row, meta)
    {
        return Ok(false);
    }
    if filter.exprs.is_empty() {
        return Ok(true);
    }
    filter.eval_exprs(&Value::Object(row.clone()), &engine.crs_context())
}

fn fields(columns: &[ColumnDef], values: Vec<Value>) -> Fields {
    columns
        .iter()
        .map(|column| column.name.clone())
        .zip(values)
        .collect()
}

fn keys(columns: &[ColumnDef]) -> Vec<String> {
    columns
        .iter()
        .filter(|column| column.primary_key)
        .map(|column| column.name.clone())
        .collect()
}
