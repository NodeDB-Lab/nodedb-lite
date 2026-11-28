// SPDX-License-Identifier: Apache-2.0

//! Prepare sparse checkpoint changes before owned source publication.
//!
//! A document change replaces every sparse entry of its document in its
//! collection. Its batch rewrites the checkpoint blob of each index it
//! changes and removes every public source row of the document.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use nodedb_types::{SparseVector, Value};

use crate::error::LiteError;
use crate::storage::engine::WriteOp;

use super::checkpoint::{SerDocument, serialize_checkpoint_marker, serialize_index_documents};
use super::key::SparseIndexKey;
use super::manager::SparseVectorManager;

struct PreparedSparseRow {
    id: String,
    fields: Vec<(SparseIndexKey, SparseVector)>,
}

pub(crate) struct PreparedSparseDocuments {
    collection: String,
    rows: Vec<PreparedSparseRow>,
    writes: Vec<WriteOp>,
}

impl PreparedSparseDocuments {
    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    /// Whether the change writes anything.
    pub(crate) fn has_writes(&self) -> bool {
        !self.writes.is_empty()
    }
}

impl SparseVectorManager {
    /// Parse changed rows and serialize affected checkpoint blobs without modifying live indexes.
    pub(crate) fn prepare_document_changes(
        &self,
        collection: &str,
        rows: &[(&str, Option<Value>)],
    ) -> Result<PreparedSparseDocuments, LiteError> {
        let rows: BTreeMap<_, _> = rows
            .iter()
            .map(|(id, row)| {
                let fields = match row {
                    Some(Value::Object(fields)) => parse_fields(collection, fields),
                    _ => Vec::new(),
                };
                ((*id).to_owned(), fields)
            })
            .collect();
        let changed_ids: HashSet<_> = rows.keys().map(String::as_str).collect();
        // A prepared clear empties the collection in the same batch.
        let clearing = self.is_clearing(collection);
        let indices = self.checkpoint_data();
        let mut affected: BTreeSet<SparseIndexKey> = indices
            .iter()
            .filter(|(key, index)| {
                key.collection() == collection
                    && changed_ids.iter().any(|id| index.contains_document(id))
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut additions: BTreeMap<&SparseIndexKey, Vec<SerDocument>> = BTreeMap::new();
        for (id, fields) in &rows {
            for (key, vector) in fields {
                affected.insert(key.clone());
                additions
                    .entry(key)
                    .or_default()
                    .push((id.clone(), vector.entries().to_vec()));
            }
        }
        let mut writes = Vec::with_capacity(affected.len().saturating_add(1));
        if !affected.is_empty() {
            writes.push(serialize_checkpoint_marker());
        }
        for key in &affected {
            let mut documents = match indices.get(key) {
                Some(index) if !clearing => index.documents(),
                _ => Vec::new(),
            };
            documents.retain(|(id, _)| !changed_ids.contains(id.as_str()));
            if let Some(added) = additions.remove(key) {
                documents.extend(added);
            }
            documents.sort_by(|a, b| a.0.cmp(&b.0));
            writes.push(serialize_index_documents(key, &documents).map_err(serialization_error)?);
        }
        drop(additions);
        drop(changed_ids);
        for id in rows.keys() {
            for key in self.sources.keys_of(collection, id) {
                writes.push(super::source::delete_op(&key, id)?);
            }
        }
        Ok(PreparedSparseDocuments {
            collection: collection.to_owned(),
            rows: rows
                .into_iter()
                .map(|(id, fields)| PreparedSparseRow { id, fields })
                .collect(),
            writes,
        })
    }

    /// The indexes of `collection` that hold document `doc_id`.
    pub(crate) fn indexes_holding(&self, collection: &str, doc_id: &str) -> u64 {
        let held = self
            .checkpoint_data()
            .iter()
            .filter(|(key, index)| {
                key.collection() == collection && index.contains_document(doc_id)
            })
            .count();
        u64::try_from(held).unwrap_or(u64::MAX)
    }

    /// Serialize owned prerequisite blobs without declaring unrelated in-memory indexes.
    pub(crate) fn stage_source_checkpoint(
        &self,
        prerequisite_collections: &[String],
    ) -> Result<Vec<WriteOp>, LiteError> {
        let collections: HashSet<_> = prerequisite_collections
            .iter()
            .map(String::as_str)
            .collect();
        // A prepared clear removes the blobs of its collections in the same batch.
        let selected: BTreeMap<_, _> = self
            .checkpoint_data()
            .iter()
            .filter(|(key, _)| {
                collections.contains(key.collection()) && !self.is_clearing(key.collection())
            })
            .collect();
        if selected.is_empty() {
            return Ok(Vec::new());
        }
        let mut writes = Vec::with_capacity(selected.len().saturating_add(1));
        writes.push(serialize_checkpoint_marker());
        for (key, index) in selected {
            writes.push(
                serialize_index_documents(key, &index.documents()).map_err(serialization_error)?,
            );
        }
        Ok(writes)
    }

    /// Apply only touched documents, and forget their removed source rows.
    pub(crate) fn publish_document_changes(&mut self, prepared: PreparedSparseDocuments) {
        for row in prepared.rows {
            self.reconcile_document_fields(&prepared.collection, &row.id, &row.fields);
            self.sources.remove_document(&prepared.collection, &row.id);
        }
    }
}

pub(super) fn parse_fields(
    collection: &str,
    fields: &HashMap<String, Value>,
) -> Vec<(SparseIndexKey, SparseVector)> {
    let mut parsed: Vec<_> = fields
        .iter()
        .filter_map(|(field, value)| {
            if field.is_empty() && fields.contains_key("_sparse") {
                return None;
            }
            let Value::String(literal) = value else {
                return None;
            };
            let vector = SparseVector::parse_literal(literal).ok()?;
            Some((SparseVectorManager::index_key(collection, field), vector))
        })
        .collect();
    parsed.sort_by(|a, b| a.0.cmp(&b.0));
    parsed
}

fn serialization_error(error: nodedb_types::error::NodeDbError) -> LiteError {
    LiteError::Serialization {
        detail: format!("preparing sparse document checkpoint: {error}"),
    }
}

#[cfg(test)]
#[path = "prepared_tests.rs"]
mod tests;
