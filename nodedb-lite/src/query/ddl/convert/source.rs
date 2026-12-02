// SPDX-License-Identifier: Apache-2.0
use std::collections::HashMap;

use nodedb_types::columnar::{ColumnDef, StrictSchema};
use nodedb_types::value::Value;

use crate::error::LiteError;
use crate::index::IndexEngine;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::super::composite_key::refuse_composite_convert;
use super::schema::document_to_row;

impl<S: StorageEngine> LiteQueryEngine<S> {
    /// Refuse to convert `collection` when its persisted descriptor declares
    /// a composite key. SQLSTATE `0A000`.
    pub(in crate::query::ddl::convert) async fn refuse_composite_source(
        &self,
        collection: &str,
    ) -> Result<(), LiteError> {
        let declared_key =
            crate::nodedb::collection::identity::load_descriptor(&*self.storage, collection)
                .await?
                .map(|descriptor| descriptor.declared_primary_key)
                .unwrap_or_default();
        refuse_composite_convert(collection, &declared_key)
    }

    /// Re-declare the indexes of `collection` over `engine` rows and build
    /// them from those rows: a conversion that failed leaves its source
    /// indexed as it was.
    pub(in crate::query::ddl::convert) async fn restore_indexes(
        &self,
        collection: &str,
        engine: IndexEngine,
    ) -> Result<(), LiteError> {
        for def in self
            .indexes
            .move_collection(&*self.storage, &self.fts_state.commits, collection, engine)
            .await?
        {
            crate::query::document_ops::indexes::rebuild_index(self, def).await?;
        }
        Ok(())
    }

    /// Decode every stored tuple of the strict collection `collection`.
    /// A tuple that does not decode fails the read: skipping it would lose
    /// the row.
    pub(in crate::query::ddl::convert) async fn decode_strict_rows(
        &self,
        collection: &str,
        schema: &StrictSchema,
    ) -> Result<Vec<Vec<Value>>, LiteError> {
        let raw = self.strict.scan_raw(collection).await?;
        let decoder = nodedb_strict::TupleDecoder::new(schema);
        raw.iter()
            .map(|tuple_bytes| {
                decoder
                    .extract_all(tuple_bytes)
                    .map_err(|e| LiteError::Corrupted {
                        detail: format!("strict tuple of '{collection}' does not decode: {e}"),
                    })
            })
            .collect()
    }

    /// Read the rows of `collection` from the CRDT store, else from the
    /// strict store, under `target_columns`. Each value lands in the target
    /// column of its field's name. A field no target column names drops.
    pub(in crate::query::ddl::convert) async fn read_convert_source(
        &self,
        collection: &str,
        target_columns: &[ColumnDef],
    ) -> Result<ConvertSource, LiteError> {
        {
            let crdt = self.crdt.lock().map_err(|_| LiteError::LockPoisoned)?;
            let listed = crdt.list_ids(collection);
            if !listed.is_empty() {
                let mut ids = Vec::with_capacity(listed.len());
                let mut rows = Vec::with_capacity(listed.len());
                for id in listed {
                    let Some(loro_val) = crdt.read(collection, &id) else {
                        continue;
                    };
                    let doc = crate::nodedb::convert::loro_value_to_document(&id, &loro_val)?;
                    rows.push(document_to_row(&doc.fields, target_columns));
                    ids.push(id);
                }
                return Ok(ConvertSource {
                    kind: SourceKind::Schemaless,
                    ids,
                    rows,
                });
            }
        }

        if let Some(schema) = self.strict.schema(collection) {
            let stored = self.decode_strict_rows(collection, &schema).await?;
            let ids = stored
                .iter()
                .map(|values| self.strict.storage_id_for_row(collection, values))
                .collect::<Result<Vec<_>, LiteError>>()?;
            let rows = stored
                .iter()
                .map(|values| {
                    let fields: HashMap<String, Value> = schema
                        .columns
                        .iter()
                        .zip(values)
                        .map(|(column, value)| (column.name.clone(), value.clone()))
                        .collect();
                    document_to_row(&fields, target_columns)
                })
                .collect();
            return Ok(ConvertSource {
                kind: SourceKind::Strict,
                ids,
                rows,
            });
        }

        Err(LiteError::Query(format!(
            "collection '{collection}' not found in any storage mode"
        )))
    }
}

/// The store a converted collection's rows come from.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(in crate::query::ddl::convert) enum SourceKind {
    /// Schemaless documents in the CRDT store.
    Schemaless,
    /// Rows of the strict store.
    Strict,
}

/// The rows of a collection a conversion moves, as its source store holds them.
pub(in crate::query::ddl::convert) struct ConvertSource {
    pub(in crate::query::ddl::convert) kind: SourceKind,
    /// The id each row's derived entries carry, in row order: the document
    /// id, or the strict storage id.
    pub(in crate::query::ddl::convert) ids: Vec<String>,
    /// Each row under the target columns.
    pub(in crate::query::ddl::convert) rows: Vec<Vec<Value>>,
}
