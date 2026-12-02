// SPDX-License-Identifier: Apache-2.0

//! Secondary-index upkeep on every in-place row write.
//!
//! An in-place write changes the live document directly: an update replayed
//! at open, or an open-time install. Hooking the index here keeps it current
//! for each of them, under the same borrow that makes the row change, so a
//! flush never sees one without the other. A prepared
//! candidate takes its index entries from its derived publication instead.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::index::IndexCatalog;
use crate::index::document::{predicted_row, row_value};

use super::reserved_fields::refuse_reserved_fields;
use super::types::{CrdtEngine, CrdtRowOp};

/// Predicted rows of one collection: `(doc_id, row after the write)`.
type PredictedRows<'a> = Vec<(&'a str, Option<Value>)>;

impl CrdtEngine {
    /// Maintain `catalog`'s document indexes from every row write from now on.
    pub fn set_index_catalog(&mut self, catalog: Arc<IndexCatalog>) {
        self.indexes = Some(catalog);
    }

    /// A document's current contents.
    fn current_row(&self, collection: &str, doc_id: &str) -> Result<Option<Value>, LiteError> {
        self.read_document(collection, doc_id)
            .map(|row| row_value(&row))
            .transpose()
    }

    /// Refuse the row writes `rows`, before any is applied, when one names a
    /// reserved field or would give a unique index a value another document
    /// holds. Rows are predicted in order, so a merge onto a row written
    /// earlier in the same batch sees that write.
    pub fn check_unique_writes(&self, rows: &[CrdtRowOp<'_>]) -> Result<(), LiteError> {
        for &(_, collection, _, fields) in rows {
            refuse_reserved_fields(collection, fields)?;
        }
        let Some(catalog) = &self.indexes else {
            return Ok(());
        };
        let mut predicted: HashMap<(&str, &str), Value> = HashMap::new();
        let mut by_collection: Vec<(&str, PredictedRows<'_>)> = Vec::new();
        for &(mode, collection, doc_id, fields) in rows {
            if !catalog.is_indexed(collection) {
                continue;
            }
            let base = match predicted.get(&(collection, doc_id)) {
                Some(row) => Some(row.clone()),
                None => self.current_row(collection, doc_id)?,
            };
            let row = predicted_row(base, mode, fields)?;
            predicted.insert((collection, doc_id), row.clone());
            match by_collection.iter_mut().find(|(c, _)| *c == collection) {
                Some((_, list)) => list.push((doc_id, Some(row))),
                None => by_collection.push((collection, vec![(doc_id, Some(row))])),
            }
        }
        for (collection, list) in by_collection {
            catalog.check_unique(collection, &list, |id| self.current_row(collection, id))?;
        }
        Ok(())
    }

    /// Bring the index entries of `doc_ids` in line with their current rows.
    /// A row that does not read as a document is a `DataException`, and no
    /// entry changes. In local-only mode each row is also marked for storage.
    pub(in crate::engine::crdt) fn sync_indexes<'a>(
        &mut self,
        collection: &str,
        doc_ids: impl IntoIterator<Item = &'a str>,
    ) -> Result<(), LiteError> {
        let ids: Vec<&str> = doc_ids.into_iter().collect();
        for id in &ids {
            self.reconcile_live_id(collection, id);
        }
        self.mark_rows_dirty(collection, ids.iter().copied());
        match &self.indexes {
            Some(catalog) => catalog.resync(collection, ids, |id| self.current_row(collection, id)),
            None => Ok(()),
        }
    }

    /// Remove every index entry of `collection`, keeping the definitions.
    #[cfg(test)]
    pub(in crate::engine::crdt) fn clear_index_entries(&self, collection: &str) {
        if let Some(catalog) = &self.indexes {
            catalog.clear_document_entries(collection);
        }
    }
}
