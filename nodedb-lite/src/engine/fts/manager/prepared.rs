// SPDX-License-Identifier: Apache-2.0

//! Prepared text statements stage changes against the live indexes, then apply them in place.
//!
//! Preparation copies no index. It stages each change as a step and reserves only
//! the growth. The source batch commits the derived writes, including the
//! incomplete-checkpoint marker. Publication then applies the steps to the live
//! indexes. Text admission serializes source writes from preparation through
//! publication, so the live indexes a statement staged against are the ones it
//! applies to. Publication then releases the id of each document the steps leave
//! held by no index.

use crate::engine::fts::{FtsIndexKey, LiteFtsIndex};
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::{Arc, Weak};

use nodedb_types::{Surrogate, Value};

use super::registry::{FtsCollectionManager, fts_err};
use super::retained::{LeaseGrowth, RetainedIndex};
use super::stage::Stage;
use super::stamp::TextStamp;
use crate::error::LiteError;

pub(crate) type OutboundDocumentTexts = Vec<(String, Vec<(String, String)>)>;

/// Surrogates one prepared statement assigns, seen by later statements of the same commit.
pub(super) struct StagedSurrogates {
    pub(super) collection: String,
    pub(super) forward: HashMap<String, u32>,
    pub(super) next_surrogate: u32,
    /// Every surrogate a step of the statement changes. Release keeps these mapped.
    pub(super) referenced: HashSet<u32>,
}

/// What one staged step does to the text of its document in its index.
pub(super) enum StepChange {
    /// End the text at `ordinal`, then index `tokens` there. Empty `tokens` only end it.
    Write { tokens: Vec<String>, ordinal: i64 },
    /// Remove the live text with no history, then every history row of the document.
    Purge,
}

impl StepChange {
    /// Whether the step leaves the document no live text in its index.
    fn leaves_no_text(&self) -> bool {
        match self {
            Self::Write { tokens, .. } => tokens.is_empty(),
            Self::Purge => true,
        }
    }
}

/// One staged change to the text of `surrogate` in `key`.
pub(super) struct TextStep {
    pub(super) key: FtsIndexKey,
    pub(super) surrogate: Surrogate,
    pub(super) change: StepChange,
}

pub(crate) struct PreparedCollectionMutation {
    pub(super) collection: String,
    pub(super) surrogates: Arc<StagedSurrogates>,
    /// Empty indexes the statement creates, with the collection's analyzer and fuzzy defaults.
    pub(super) created: HashMap<FtsIndexKey, LiteFtsIndex>,
    /// Memory each index gains, reserved before the commit.
    pub(super) growth: HashMap<FtsIndexKey, LeaseGrowth>,
    pub(super) steps: VecDeque<TextStep>,
    pub(super) purges: Vec<TextStep>,
    pub(super) emptied: HashSet<u32>,
    pub(super) installed: bool,
}

pub(crate) enum TextPreparation {
    Publish(PreparedCollectionMutation),
    Suspend { collection: String, reason: String },
}

pub(crate) struct PreparedTextRow<'a> {
    pub(crate) id: &'a str,
    pub(crate) body: Option<&'a Value>,
    pub(crate) stamp: TextStamp,
    /// An explicit spatial contribution, including removal. None leaves ordinary field behavior.
    pub(crate) geohash: Option<Option<&'a str>>,
}

pub(super) fn outbound_pairs_for_body(
    collection: &str,
    id: &str,
    body: Option<&Value>,
    declaration: Option<&crate::engine::fts::catalog::SearchDeclaration>,
) -> Result<Vec<(String, String)>, LiteError> {
    match body {
        Some(Value::Object(fields)) => Ok(super::fields::selected_texts(fields, declaration)
            .into_iter()
            .filter(|(field, _)| !field.is_empty())
            .map(|(field, text)| (field.to_owned(), text.to_owned()))
            .collect()),
        Some(_) => Err(fts_err(
            collection,
            format!("document '{id}' is not an object. Supply its materialized fields"),
        )),
        None => Ok(Vec::new()),
    }
}

impl FtsCollectionManager {
    /// Hold text admission through preparation, storage, and publication.
    #[cfg(test)]
    pub(crate) fn prepare_collection_documents(
        &mut self,
        collection: &str,
        rows: &[(&str, Option<Value>)],
        stamp: TextStamp,
    ) -> Result<(PreparedCollectionMutation, OutboundDocumentTexts), LiteError> {
        let versions: Vec<_> = rows
            .iter()
            .map(|(id, body)| PreparedTextRow {
                id,
                body: body.as_ref(),
                stamp,
                geohash: None,
            })
            .collect();
        self.prepare_collection_versions(collection, &versions, false)
    }

    /// Prepare document text mutations, degrading to collection suspension on FTS budget exhaustion.
    pub(crate) fn prepare_collection_documents_degradable(
        &mut self,
        collection: &str,
        rows: &[(&str, Option<Value>)],
        stamp: TextStamp,
    ) -> Result<(TextPreparation, OutboundDocumentTexts), LiteError> {
        if let Some(reason) = self.suspended.get(collection).cloned() {
            let outbound = self.extract_outbound_texts(collection, rows)?;
            return Ok((
                TextPreparation::Suspend {
                    collection: collection.to_owned(),
                    reason,
                },
                outbound,
            ));
        }
        let versions: Vec<_> = rows
            .iter()
            .map(|(id, body)| PreparedTextRow {
                id,
                body: body.as_ref(),
                stamp,
                geohash: None,
            })
            .collect();
        self.prepare_collection_versions_degradable(collection, &versions, false)
    }

    /// Prepare versioned text mutations, degrading to collection suspension on FTS budget exhaustion.
    ///
    /// Already-suspended collections skip local staging immediately while still validating row
    /// shapes and returning full [`OutboundDocumentTexts`] for Origin sync.
    pub(crate) fn prepare_collection_versions_degradable(
        &mut self,
        collection: &str,
        rows: &[PreparedTextRow<'_>],
        owns_system: bool,
    ) -> Result<(TextPreparation, OutboundDocumentTexts), LiteError> {
        if let Some(reason) = self.suspended.get(collection).cloned() {
            let outbound = self.extract_outbound_version_texts(collection, rows)?;
            return Ok((
                TextPreparation::Suspend {
                    collection: collection.to_owned(),
                    reason,
                },
                outbound,
            ));
        }
        match self.prepare_collection_versions(collection, rows, owns_system) {
            Ok((prepared, outbound)) => Ok((TextPreparation::Publish(prepared), outbound)),
            Err(LiteError::Backpressure { detail }) => {
                let outbound = self.extract_outbound_version_texts(collection, rows)?;
                Ok((
                    TextPreparation::Suspend {
                        collection: collection.to_owned(),
                        reason: detail,
                    },
                    outbound,
                ))
            }
            Err(other) => Err(other),
        }
    }

    fn extract_outbound_version_texts(
        &self,
        collection: &str,
        rows: &[PreparedTextRow<'_>],
    ) -> Result<OutboundDocumentTexts, LiteError> {
        let declaration = self.declaration_for(collection);
        let mut outbound = Vec::with_capacity(rows.len());
        for version in rows {
            let pairs = outbound_pairs_for_body(collection, version.id, version.body, declaration)?;
            outbound.push((version.id.to_owned(), pairs));
        }
        Ok(outbound)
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
        let pending = self.pending_stages(collection)?;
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
                        stage.index_version(surrogate, fields, version.stamp)?;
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
                        stage.remove_version(surrogate, version.stamp)?;
                    }
                    Vec::new()
                }
            };
            if let (Some(surrogate), Some(geohash)) = (surrogate, version.geohash) {
                stage.index_text(
                    "_geohash",
                    surrogate,
                    geohash.unwrap_or_default(),
                    version.stamp,
                )?;
            }
            outbound.push((id.to_owned(), pairs));
        }
        let prepared = stage.finish();
        self.staged.push(Arc::downgrade(&prepared.surrogates));
        Ok((prepared, outbound))
    }

    /// The unpublished statements of the open commit.
    ///
    /// A second statement on `collection` in the same commit is refused,
    /// because it can stage only against published text.
    pub(super) fn pending_stages(
        &mut self,
        collection: &str,
    ) -> Result<Vec<Arc<StagedSurrogates>>, LiteError> {
        self.staged.retain(|stage| stage.strong_count() != 0);
        let pending: Vec<Arc<StagedSurrogates>> =
            self.staged.iter().filter_map(Weak::upgrade).collect();
        if pending.iter().any(|stage| stage.collection == collection) {
            return Err(fts_err(
                collection,
                "a prepared text write of this collection is not published yet. Commit it before staging another",
            ));
        }
        Ok(pending)
    }

    fn install_mutation(
        &mut self,
        prepared: &mut PreparedCollectionMutation,
    ) -> Result<(), LiteError> {
        if prepared.installed {
            return Ok(());
        }
        if !prepared.surrogates.forward.is_empty() {
            for (id, &surrogate) in &prepared.surrogates.forward {
                self.id_to_surrogate.insert(id.clone(), surrogate);
                self.surrogate_to_id.insert(surrogate, id.clone());
            }
            self.mark_surrogates_dirty();
        }
        self.next_surrogate = self.next_surrogate.max(prepared.surrogates.next_surrogate);
        for (key, index) in prepared.created.drain() {
            let is_new = !self.indices.contains_key(&key);
            self.indices.entry(key.clone()).or_insert(index);
            self.mark_index_dirty(key, is_new);
        }
        for (key, growth) in prepared.growth.drain() {
            match self.retained.get_mut(&key) {
                Some(lease) => lease.absorb(growth, Arc::clone(&self.governor), &key)?,
                None => {
                    let lease =
                        RetainedIndex::from_growth(growth, Arc::clone(&self.governor), &key)?;
                    self.retained.insert(key, lease);
                }
            }
        }
        prepared.installed = true;
        Ok(())
    }

    /// Apply up to `chunk_size` non-purge steps of `prepared` in place.
    ///
    /// Returns whether any step remains in `prepared.steps`. Skips execution
    /// while an open clear covers the collection. Purge steps move aside until
    /// [`Self::finish_collection_documents`].
    pub(crate) fn apply_chunk(
        &mut self,
        prepared: &mut PreparedCollectionMutation,
        chunk_size: usize,
    ) -> Result<bool, LiteError> {
        if chunk_size == 0 || self.is_clearing(&prepared.collection) {
            return Ok(false);
        }
        if let Err(error) = self.install_mutation(prepared) {
            self.stale.insert(prepared.collection.clone());
            return Err(error);
        }
        for _ in 0..chunk_size {
            let Some(step) = prepared.steps.pop_front() else {
                break;
            };
            if step.change.leaves_no_text() {
                prepared.emptied.insert(step.surrogate.0);
            }
            if matches!(step.change, StepChange::Purge) {
                prepared.purges.push(step);
                continue;
            }
            if let Err(error) = self.apply_step(&prepared.collection, &step) {
                self.stale.insert(prepared.collection.clone());
                return Err(error);
            }
        }
        Ok(!prepared.steps.is_empty())
    }

    /// Finish a committed statement's steps under the reader gate: install if
    /// needed, apply any remaining write or purge steps, and release unheld ids.
    pub(crate) fn finish_collection_documents(
        &mut self,
        mut prepared: PreparedCollectionMutation,
    ) -> Result<(), LiteError> {
        if let Err(error) = self.install_mutation(&mut prepared) {
            self.stale.insert(prepared.collection.clone());
            return Err(error);
        }
        let PreparedCollectionMutation {
            collection,
            surrogates,
            steps,
            purges,
            mut emptied,
            ..
        } = prepared;
        // The statement no longer counts as unpublished, so its own steps keep nothing mapped.
        drop(surrogates);
        for step in steps.into_iter().chain(purges) {
            if step.change.leaves_no_text() {
                emptied.insert(step.surrogate.0);
            }
            if let Err(error) = self.apply_step(&collection, &step) {
                self.stale.insert(collection);
                return Err(error);
            }
        }
        self.release_unheld(emptied)
    }

    /// Apply a committed statement's steps to the live indexes in place.
    ///
    /// The reserved growth and the surrogates publish first. A step that fails
    /// leaves the collection's text short of a committed row. The collection then
    /// refuses reads and writes until a rebuild from stored rows replaces it.
    /// After every step applies, the id of each document a step left without
    /// live text is released when no index of any collection holds it.
    pub(crate) fn publish_collection_documents(
        &mut self,
        mut prepared: PreparedCollectionMutation,
    ) -> Result<(), LiteError> {
        while self.apply_chunk(&mut prepared, usize::MAX)? {}
        self.finish_collection_documents(prepared)
    }

    fn apply_step(&mut self, collection: &str, step: &TextStep) -> Result<(), LiteError> {
        let index = self.indices.get_mut(&step.key).ok_or_else(|| {
            fts_err(
                collection,
                format!("index '{}' is absent at publication", step.key),
            )
        })?;
        let res = match &step.change {
            StepChange::Purge => {
                super::versioned::purge_at(collection, index, &step.key, step.surrogate)?;
                if let Some(lease) = self.retained.get_mut(&step.key) {
                    lease.purge_surrogate(Arc::clone(&self.governor), &step.key, step.surrogate);
                }
                Ok(())
            }
            StepChange::Write { tokens, ordinal } => {
                super::versioned::retract_at(
                    collection,
                    index,
                    &step.key,
                    step.surrogate,
                    *ordinal,
                )?;
                if tokens.is_empty() {
                    Ok(())
                } else {
                    super::versioned::index_at(
                        collection,
                        index,
                        &step.key,
                        step.surrogate,
                        tokens,
                        *ordinal,
                    )
                }
            }
        };
        if res.is_ok() {
            self.mark_index_dirty(step.key.clone(), false);
        }
        res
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

    /// Refuse `collection` while its text index is suspended due to memory pressure.
    pub(super) fn refuse_suspended(&self, collection: &str) -> Result<(), LiteError> {
        if let Some(reason) = self.suspended.get(collection) {
            return Err(LiteError::FtsSearch {
                collection: collection.to_owned(),
                detail: format!(
                    "full-text search on '{collection}' is suspended due to FTS memory pressure ({reason}). Increase memory_budget_bytes, narrow indexed fields with CREATE SEARCH INDEX, or TRUNCATE the collection"
                ),
            });
        }
        Ok(())
    }

    /// Refuse `collection` when its live text index is either stale or suspended.
    pub(super) fn refuse_degraded(&self, collection: &str) -> Result<(), LiteError> {
        self.refuse_stale(collection)?;
        self.refuse_suspended(collection)
    }
}
