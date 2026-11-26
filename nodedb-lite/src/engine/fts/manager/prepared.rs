// SPDX-License-Identifier: Apache-2.0

//! Prepared text statements stage changes against the live indexes, then apply them in place.
//!
//! Preparation copies no index. It stages each change as a step and reserves only
//! the growth. The source batch commits the derived writes, including the
//! incomplete-checkpoint marker. Publication then applies the steps to the live
//! indexes. Text admission serializes source writes from preparation through
//! publication, so the live indexes a statement staged against are the ones it
//! applies to.

use crate::engine::fts::{FtsIndexKey, LiteFtsIndex};
use std::collections::HashMap;
use std::sync::{Arc, Weak};

use nodedb_types::{Surrogate, Value};

use super::registry::{FtsCollectionManager, fts_err};
use super::retained::{LeaseGrowth, RetainedIndex};
use super::stage::Stage;
use crate::error::LiteError;

pub(crate) type OutboundDocumentTexts = Vec<(String, Vec<(String, String)>)>;

/// Surrogates one prepared statement assigns, seen by later statements of the same commit.
pub(super) struct StagedSurrogates {
    pub(super) collection: String,
    pub(super) forward: HashMap<String, u32>,
    pub(super) next_surrogate: u32,
}

/// One staged change: end `surrogate`'s text in `key` at `ordinal`, then index `tokens` there.
///
/// Empty `tokens` only end the text.
pub(super) struct TextStep {
    pub(super) key: FtsIndexKey,
    pub(super) surrogate: Surrogate,
    pub(super) tokens: Vec<String>,
    pub(super) ordinal: i64,
}

pub(crate) struct PreparedCollectionMutation {
    pub(super) collection: String,
    pub(super) surrogates: Arc<StagedSurrogates>,
    /// Empty indexes the statement creates, with the collection's analyzer and fuzzy defaults.
    pub(super) created: HashMap<FtsIndexKey, LiteFtsIndex>,
    /// Memory each index gains, reserved before the commit.
    pub(super) growth: HashMap<FtsIndexKey, LeaseGrowth>,
    pub(super) steps: Vec<TextStep>,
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
        &mut self,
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

    /// Stage `rows` of `collection` in order.
    ///
    /// `owns_system` lets a removal reach the `_geohash` index too.
    /// A second statement on `collection` in the same commit is refused,
    /// because it can stage only against published text.
    pub(crate) fn prepare_collection_versions(
        &mut self,
        collection: &str,
        rows: &[PreparedTextRow<'_>],
        owns_system: bool,
    ) -> Result<(PreparedCollectionMutation, OutboundDocumentTexts), LiteError> {
        self.refuse_stale(collection)?;
        self.staged.retain(|stage| stage.strong_count() != 0);
        let pending: Vec<Arc<StagedSurrogates>> =
            self.staged.iter().filter_map(Weak::upgrade).collect();
        if pending.iter().any(|stage| stage.collection == collection) {
            return Err(fts_err(
                collection,
                "a prepared text write of this collection is not published yet. Commit it before staging another",
            ));
        }
        let mut stage = Stage::new(self, collection, owns_system, pending);
        let mut outbound = Vec::with_capacity(rows.len());
        for version in rows {
            let id = version.id;
            let surrogate = match (stage.lookup(id), version.body.is_some()) {
                (Some(surrogate), _) => Some(surrogate),
                (None, false) => None,
                (None, true) => Some(stage.assign(id)?),
            };
            let pairs = match version.body {
                Some(Value::Object(fields)) => {
                    if let Some(surrogate) = surrogate {
                        stage.index_version(surrogate, fields, version.ordinal)?;
                    }
                    super::fields::selected_texts(fields, stage.declaration())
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
                        stage.remove_version(surrogate, version.ordinal)?;
                    }
                    Vec::new()
                }
            };
            if let (Some(surrogate), Some(geohash)) = (surrogate, version.geohash) {
                stage.index_text(
                    "_geohash",
                    surrogate,
                    geohash.unwrap_or_default(),
                    version.ordinal,
                )?;
            }
            outbound.push((id.to_owned(), pairs));
        }
        let prepared = stage.finish();
        self.staged.push(Arc::downgrade(&prepared.surrogates));
        Ok((prepared, outbound))
    }

    /// Apply a committed statement's steps to the live indexes in place.
    ///
    /// The reserved growth and the surrogates publish first. A step that fails
    /// leaves the collection's text short of a committed row. The collection then
    /// refuses reads and writes until a rebuild from stored rows replaces it.
    pub(crate) fn publish_collection_documents(
        &mut self,
        prepared: PreparedCollectionMutation,
    ) -> Result<(), LiteError> {
        let PreparedCollectionMutation {
            collection,
            surrogates,
            created,
            growth,
            steps,
        } = prepared;
        for (id, &surrogate) in &surrogates.forward {
            self.id_to_surrogate.insert(id.clone(), surrogate);
            self.surrogate_to_id.insert(surrogate, id.clone());
        }
        self.next_surrogate = self.next_surrogate.max(surrogates.next_surrogate);
        for (key, index) in created {
            self.indices.entry(key).or_insert(index);
        }
        for (key, growth) in growth {
            match self.retained.get_mut(&key) {
                Some(lease) => lease.absorb(growth),
                None => {
                    self.retained
                        .insert(key, RetainedIndex::from_growth(growth));
                }
            }
        }
        for step in steps {
            if let Err(error) = self.apply_step(&collection, &step) {
                self.stale.insert(collection);
                return Err(error);
            }
        }
        Ok(())
    }

    fn apply_step(&mut self, collection: &str, step: &TextStep) -> Result<(), LiteError> {
        let index = self.indices.get_mut(&step.key).ok_or_else(|| {
            fts_err(
                collection,
                format!("index '{}' is absent at publication", step.key),
            )
        })?;
        super::versioned::retract_at(collection, index, &step.key, step.surrogate, step.ordinal)?;
        if step.tokens.is_empty() {
            return Ok(());
        }
        super::versioned::index_at(
            collection,
            index,
            &step.key,
            step.surrogate,
            &step.tokens,
            step.ordinal,
        )
    }

    /// Refuse `collection` while its live text lacks a committed write.
    pub(super) fn refuse_stale(&self, collection: &str) -> Result<(), LiteError> {
        if self.stale.contains(collection) {
            return Err(LiteError::FtsSearch {
                collection: collection.to_owned(),
                detail: "the text index lacks a committed write. Reopen the database to rebuild it from stored rows".into(),
            });
        }
        Ok(())
    }
}
