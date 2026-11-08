// SPDX-License-Identifier: Apache-2.0

//! Prepare sparse checkpoint changes before owned source publication.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use nodedb_types::{SparseVector, Value};

use crate::error::LiteError;
use crate::storage::engine::WriteOp;

use super::checkpoint::{SerDocument, serialize_index_documents, serialize_index_keys};
use super::manager::SparseVectorManager;

struct PreparedSparseRow {
    id: String,
    fields: Vec<(String, SparseVector)>,
}

pub(crate) struct PreparedSparseDocuments {
    collection: String,
    rows: Vec<PreparedSparseRow>,
    index_keys: Vec<String>,
    writes: Vec<WriteOp>,
}

impl PreparedSparseDocuments {
    pub(crate) fn take_writes(&mut self) -> Vec<WriteOp> {
        std::mem::take(&mut self.writes)
    }

    pub(crate) fn index_keys(&self) -> &[String] {
        &self.index_keys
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
        let indices = self.checkpoint_data();
        let prefix = format!("{collection}:");
        let mut affected: BTreeSet<String> = indices
            .iter()
            .filter(|(key, index)| {
                key.starts_with(&prefix) && changed_ids.iter().any(|id| index.contains_document(id))
            })
            .map(|(key, _)| key.clone())
            .collect();
        let mut additions: BTreeMap<&str, Vec<SerDocument>> = BTreeMap::new();
        for (id, fields) in &rows {
            for (key, vector) in fields {
                affected.insert(key.clone());
                additions
                    .entry(key.as_str())
                    .or_default()
                    .push((id.clone(), vector.entries().to_vec()));
            }
        }
        let index_keys: Vec<_> = affected.into_iter().collect();
        let mut writes = Vec::with_capacity(index_keys.len());
        for key in &index_keys {
            let mut documents = indices
                .get(key)
                .map(|index| index.documents())
                .unwrap_or_default();
            documents.retain(|(id, _)| !changed_ids.contains(id.as_str()));
            if let Some(added) = additions.remove(key.as_str()) {
                documents.extend(added);
            }
            documents.sort_by(|a, b| a.0.cmp(&b.0));
            writes.push(serialize_index_documents(key, &documents).map_err(serialization_error)?);
        }
        drop(additions);
        drop(changed_ids);
        Ok(PreparedSparseDocuments {
            collection: collection.to_owned(),
            rows: rows
                .into_iter()
                .map(|(id, fields)| PreparedSparseRow { id, fields })
                .collect(),
            index_keys,
            writes,
        })
    }

    /// Serialize prerequisite collection blobs and one shared key list before source handoff.
    pub(crate) fn stage_source_checkpoint(
        &self,
        prerequisite_collections: &[String],
        candidate_index_keys: &[String],
    ) -> Result<Vec<WriteOp>, LiteError> {
        let prefixes: Vec<_> = prerequisite_collections
            .iter()
            .map(|collection| format!("{collection}:"))
            .collect();
        let indices = self.checkpoint_data();
        let selected: BTreeMap<_, _> = indices
            .iter()
            .filter(|(key, _)| {
                prefixes
                    .iter()
                    .any(|prefix| key.starts_with(prefix.as_str()))
            })
            .collect();
        if selected.is_empty() && candidate_index_keys.is_empty() {
            return Ok(Vec::new());
        }
        let mut keys: BTreeSet<_> = indices.keys().cloned().collect();
        keys.extend(candidate_index_keys.iter().cloned());
        let keys: Vec<_> = keys.into_iter().collect();
        let mut writes = Vec::with_capacity(selected.len().saturating_add(1));
        writes.push(serialize_index_keys(&keys).map_err(serialization_error)?);
        for (key, index) in selected {
            writes.push(
                serialize_index_documents(key, &index.documents()).map_err(serialization_error)?,
            );
        }
        Ok(writes)
    }

    /// Apply only touched documents, retaining unrelated manual writes made during storage handoff.
    pub(crate) fn publish_document_changes(&mut self, prepared: PreparedSparseDocuments) {
        for row in prepared.rows {
            self.reconcile_document_fields(&prepared.collection, &row.id, &row.fields);
        }
    }
}

pub(super) fn parse_fields(
    collection: &str,
    fields: &HashMap<String, Value>,
) -> Vec<(String, SparseVector)> {
    let mut parsed: Vec<_> = fields
        .iter()
        .filter_map(|(field, value)| {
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
