// SPDX-License-Identifier: Apache-2.0

//! Collection candidates preserve live postings and every retained text version.

use crate::engine::fts::FtsIndexKey;
use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::{Surrogate, Value};

use super::registry::{FtsCollectionManager, fts_err, index_key, key_of_collection};
use super::replacement::CollectionReplacement;
use super::retained::RetainedIndex;
use crate::error::LiteError;

pub(crate) type OutboundDocumentTexts = Vec<(String, Vec<(String, String)>)>;

pub(crate) struct PreparedCollectionMutation {
    replacement: CollectionReplacement,
    forward: HashMap<String, u32>,
    reverse: HashMap<u32, String>,
    next_surrogate: u32,
    system_key: FtsIndexKey,
    owns_system: bool,
}

pub(crate) struct PreparedTextRow<'a> {
    pub(crate) id: &'a str,
    pub(crate) body: Option<&'a Value>,
    pub(crate) ordinal: i64,
    /// An explicit spatial contribution, including removal. None leaves ordinary field behavior.
    pub(crate) geohash: Option<Option<&'a str>>,
}

impl FtsCollectionManager {
    /// Hold text admission through preparation, storage, and publication.
    pub(crate) fn prepare_collection_documents(
        &self,
        collection: &str,
        rows: &[(&str, Option<Value>)],
        ordinal: i64,
    ) -> Result<(PreparedCollectionMutation, OutboundDocumentTexts), LiteError> {
        let versions: Vec<_> = rows
            .iter()
            .map(|(id, body)| PreparedTextRow {
                id,
                body: body.as_ref(),
                ordinal,
                geohash: None,
            })
            .collect();
        self.prepare_collection_versions(collection, &versions, false)
    }

    pub(crate) fn prepare_collection_versions(
        &self,
        collection: &str,
        rows: &[PreparedTextRow<'_>],
        owns_system: bool,
    ) -> Result<(PreparedCollectionMutation, OutboundDocumentTexts), LiteError> {
        let mut replacement = CollectionReplacement {
            collection: collection.to_owned(),
            record: self.current_declaration_record(collection),
            indices: HashMap::new(),
            governor: Arc::clone(&self.governor),
            retained: HashMap::new(),
            defaults: (
                self.collection_analyzers
                    .get(collection)
                    .cloned()
                    .unwrap_or_else(|| "standard".to_owned()),
                self.collection_fuzzy_defaults
                    .get(collection)
                    .copied()
                    .unwrap_or(false),
            ),
        };
        let system = index_key(collection, "_geohash");
        for (key, index) in &self.indices {
            if key_of_collection(key, collection) && (owns_system || key != &system) {
                let retained = RetainedIndex::reserve_clone(
                    Arc::clone(&self.governor),
                    key,
                    index.estimated_clone_bytes(),
                )?;
                replacement
                    .indices
                    .insert(key.clone(), index.clone_for_preparation());
                replacement.retained.insert(key.clone(), retained);
            }
        }
        let mut prepared = PreparedCollectionMutation {
            replacement,
            forward: HashMap::new(),
            reverse: HashMap::new(),
            next_surrogate: self.next_surrogate,
            system_key: system,
            owns_system,
        };
        let mut outbound = Vec::with_capacity(rows.len());
        for version in rows {
            let id = version.id;
            let row = version.body;
            let ordinal = version.ordinal;
            let surrogate = self
                .lookup_surrogate(id)
                .or_else(|| prepared.forward.get(id).copied().map(Surrogate));
            let surrogate = match (surrogate, row.is_some()) {
                (Some(surrogate), _) => Some(surrogate),
                (None, false) => None,
                (None, true) => {
                    let surrogate = prepared.next_surrogate;
                    prepared.next_surrogate = surrogate.checked_add(1).ok_or_else(|| {
                        fts_err(collection, format!("no surrogate left for document '{id}': all u32 surrogates are assigned"))
                    })?;
                    prepared.forward.insert(id.to_owned(), surrogate);
                    prepared.reverse.insert(surrogate, id.to_owned());
                    Some(Surrogate(surrogate))
                }
            };
            let pairs = match row {
                Some(Value::Object(fields)) => {
                    if let Some(surrogate) = surrogate {
                        prepared
                            .replacement
                            .index_version(surrogate, fields, ordinal)?;
                    }
                    super::fields::selected_texts(
                        fields,
                        prepared.replacement.record.declaration.as_ref(),
                    )
                    .into_iter()
                    .filter(|(field, _)| !field.is_empty())
                    .map(|(field, text)| (field.to_owned(), text.to_owned()))
                    .collect()
                }
                Some(_) => {
                    return Err(fts_err(
                        collection,
                        format!("document '{id}' is not an object. Supply its materialized fields"),
                    ));
                }
                None => {
                    if let Some(surrogate) = surrogate {
                        prepared.replacement.remove_version(surrogate, ordinal)?;
                    }
                    Vec::new()
                }
            };
            if let (Some(surrogate), Some(geohash)) = (surrogate, version.geohash) {
                prepared.replacement.index_text(
                    "_geohash",
                    surrogate,
                    geohash.unwrap_or_default(),
                    ordinal,
                )?;
            }
            outbound.push((id.to_owned(), pairs));
        }
        Ok((prepared, outbound))
    }

    pub(crate) fn publish_collection_documents(&mut self, prepared: PreparedCollectionMutation) {
        self.id_to_surrogate.extend(prepared.forward);
        self.surrogate_to_id.extend(prepared.reverse);
        self.next_surrogate = self.next_surrogate.max(prepared.next_surrogate);
        let CollectionReplacement {
            collection,
            indices,
            retained,
            ..
        } = prepared.replacement;
        self.indices.retain(|key, _| {
            !key_of_collection(key, &collection)
                || (!prepared.owns_system && key == &prepared.system_key)
        });
        self.retained.retain(|key, _| {
            !key_of_collection(key, &collection)
                || (!prepared.owns_system && key == &prepared.system_key)
        });
        self.indices.extend(indices);
        self.retained.extend(retained);
    }
}
