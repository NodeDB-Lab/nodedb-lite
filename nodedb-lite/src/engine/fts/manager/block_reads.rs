// SPDX-License-Identifier: Apache-2.0

//! Phrase and score reads of [`FtsCollectionManager`] inside a transaction
//! block.
//!
//! Each reads the index through the block's [`StagedView`], as
//! [`FtsCollectionManager::search_in_block`] does: a row the block wrote
//! hides its indexed version and competes from its analyzed tokens.

use std::collections::{BTreeSet, HashMap, HashSet};

use nodedb_fts::FtsSearchParams;
use nodedb_fts::backend::FtsBackend;
use nodedb_fts::posting::QueryMode as FtsQueryMode;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::{Surrogate, SurrogateBitmap};

use super::block::{BlockDocuments, BlockSearch};
use super::cut::{staged_query, token_anchor};
use super::phrase::{TermPositions, phrase_anchor, phrase_score, term_positions};
use super::registry::{FtsCollectionManager, FtsResult, index_key, key_of_collection, read_err};
use super::search::Resolved;
use crate::error::LiteError;

/// One phrase query inside a block.
pub(crate) struct BlockPhrase<'a> {
    pub(crate) collection: &'a str,
    /// The field whose index the query reads. Empty reads the whole-document index.
    pub(crate) field: &'a str,
    pub(crate) terms: &'a [String],
    pub(crate) top_k: usize,
    pub(crate) params: &'a TextSearchParams,
    /// When `Some`, only these documents are eligible, staged ones included.
    pub(crate) allowed: Option<&'a HashSet<String>>,
    /// The rows of the collection the block wrote.
    pub(crate) staged: &'a BlockDocuments,
}

impl FtsCollectionManager {
    /// Every document some index of `collection` holds, in id order.
    pub(crate) fn held_documents(&self, collection: &str) -> Result<Vec<String>, LiteError> {
        let mut held = BTreeSet::new();
        for (key, index) in &self.indices {
            if !key_of_collection(key, collection) {
                continue;
            }
            for (&surrogate, doc_id) in &self.surrogate_to_id {
                let length = index
                    .backend()
                    .read_doc_length(0, 0, key.scope(), Surrogate(surrogate))
                    .map_err(|error| read_err(collection, error))?;
                if length.is_some() {
                    held.insert(doc_id.clone());
                }
            }
        }
        Ok(held.into_iter().collect())
    }

    /// [`Self::phrase_search`] inside a block: indexed rows the block wrote
    /// are hidden, and each staged row matches from its analyzed tokens.
    pub(crate) fn phrase_search_in_block(
        &self,
        phrase: BlockPhrase<'_>,
    ) -> Result<Vec<FtsResult>, LiteError> {
        let BlockPhrase {
            collection,
            field,
            terms,
            top_k,
            params,
            allowed,
            staged,
        } = phrase;
        self.refuse_degraded(collection)?;
        if terms.is_empty() {
            return Ok(Vec::new());
        }
        let scratch;
        let index = match self.resolve(collection, field) {
            Ok(Some(index)) => index,
            Err(e @ LiteError::FtsSearch { .. }) => return Err(e),
            resolved => {
                if !self.stages_text(collection, field, staged) {
                    return resolved.map(|_| Vec::new());
                }
                scratch = self.scratch_index(collection)?;
                Resolved {
                    key: index_key(collection, field),
                    idx: &scratch,
                }
            }
        };
        let text = terms.join(" ");
        let tokens = index
            .idx
            .analyze_for_collection(0, 0, index.key.collection(), &text)
            .map_err(|error| read_err(collection, error))?;
        if tokens.is_empty() {
            return Ok(Vec::new());
        }
        let surrogates = self.block_surrogates(staged);
        let view = self.staged_view(collection, field, &index, staged, &surrogates)?;
        let eligible: Option<SurrogateBitmap> = allowed.map(|ids| {
            ids.iter()
                .filter_map(|id| {
                    surrogates
                        .by_id
                        .get(id)
                        .copied()
                        .or_else(|| self.lookup_surrogate(id))
                })
                .collect()
        });
        let admits = |doc: Surrogate| eligible.as_ref().is_none_or(|ids| ids.contains(doc));
        let per_term: Vec<TermPositions> = tokens
            .iter()
            .map(|token| term_positions(&index, token))
            .collect();
        let mut anchored: Vec<(Surrogate, u32)> = per_term
            .first()
            .map(|first| {
                first
                    .keys()
                    .copied()
                    .filter(|&doc| admits(doc) && !view.hides(doc))
                    .filter_map(|doc| phrase_anchor(doc, &per_term).map(|at| (doc, at)))
                    .collect()
            })
            .unwrap_or_default();
        anchored.extend(
            view.docs()
                .iter()
                .filter(|doc| admits(doc.doc_id))
                .filter_map(|doc| token_anchor(&doc.tokens, &tokens).map(|at| (doc.doc_id, at))),
        );
        if anchored.is_empty() {
            return Ok(Vec::new());
        }
        // Every match holds all tokens, so an AND query over the matches
        // returns a score for each of them.
        let prefilter: SurrogateBitmap = anchored.iter().map(|&(doc, _)| doc).collect();
        let scores: HashMap<Surrogate, (f32, bool)> = staged_query(
            collection,
            &index,
            FtsSearchParams {
                query: &text,
                top_k: anchored.len(),
                fuzzy_enabled: params.fuzzy,
                mode: FtsQueryMode::And,
                prefilter: Some(&prefilter),
            },
            Some(&view),
        )?
        .into_iter()
        .map(|hit| (hit.doc_id, (hit.score, hit.fuzzy)))
        .collect();
        let mut hits = anchored
            .into_iter()
            .map(|(doc, earliest)| -> Result<FtsResult, LiteError> {
                let (score, fuzzy) = scores.get(&doc).copied().unwrap_or((0.0, false));
                let doc_id = match surrogates.synthetic.get(&doc.0) {
                    Some(id) => id.clone(),
                    None => self.doc_id_of(collection, doc)?.to_owned(),
                };
                Ok(FtsResult {
                    doc_id,
                    score: phrase_score(score, earliest),
                    fuzzy,
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        hits.sort_by(|a, b| b.score.total_cmp(&a.score));
        hits.truncate(top_k);
        Ok(hits)
    }

    /// [`Self::scan_all_with_scores`] inside a block.
    ///
    /// An indexed row the block wrote leaves. Each staged row that holds
    /// text in the index joins with its staged score, `0.0` when the query
    /// does not match it.
    pub(crate) fn scan_all_with_scores_in_block(
        &self,
        search: BlockSearch<'_>,
    ) -> Result<Vec<(String, f32)>, LiteError> {
        let BlockSearch {
            collection,
            field,
            query,
            params,
            allowed,
            staged,
            ..
        } = search;
        let mut scored: Vec<(String, f32)> = self
            .scan_all_with_scores(collection, field, query, params, allowed)?
            .into_iter()
            .filter(|(id, _)| !staged.contains_key(id))
            .collect();
        let holders: HashSet<String> = staged
            .iter()
            .filter(|(id, _)| allowed.is_none_or(|ids| ids.contains(*id)))
            .filter_map(|(id, fields)| {
                fields
                    .as_ref()
                    .filter(|fields| !self.staged_text(collection, field, fields).is_empty())
                    .map(|_| id.clone())
            })
            .collect();
        if holders.is_empty() {
            return Ok(scored);
        }
        let matched: HashMap<String, f32> = self
            .search_in_block(BlockSearch {
                collection,
                field,
                query,
                top_k: holders.len(),
                params,
                allowed: Some(&holders),
                staged,
            })?
            .into_iter()
            .map(|hit| (hit.doc_id, hit.score))
            .collect();
        let mut staged_scores: Vec<(String, f32)> = holders
            .into_iter()
            .map(|id| {
                let score = matched.get(&id).copied().unwrap_or(0.0);
                (id, score)
            })
            .collect();
        staged_scores.sort_by(|a, b| a.0.cmp(&b.0));
        scored.extend(staged_scores);
        Ok(scored)
    }
}
