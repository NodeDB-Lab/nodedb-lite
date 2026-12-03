// SPDX-License-Identifier: Apache-2.0

//! BM25 reads of [`FtsCollectionManager`] inside a transaction block.
//!
//! A block's text is not in the index until the block commits. A read
//! inside the block reads the index through a [`StagedView`], as Origin's
//! transaction view does:
//! - every row the block wrote hides its indexed version;
//! - every staged row that holds text in the index enters with the tokens
//!   the collection's analyzer gives its text;
//! - staged rows score with the same query semantics and BM25 formula as
//!   indexed rows, against the live index's corpus statistics.
//!
//! The corpus statistics stay the live ones, so a staged row's score is the
//! score it would take among the published rows. A row new to the index
//! takes a surrogate from the top of the range, which no indexed row holds.

use std::collections::{HashMap, HashSet};

use nodedb_fts::{FtsSearchParams, StagedDoc, StagedView};
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;
use nodedb_types::{Surrogate, SurrogateBitmap};

use super::registry::{FtsCollectionManager, FtsResult, fts_err, index_key, resident_index};
use super::search::{Resolved, fts_mode};
use crate::engine::fts::LiteFtsIndex;
use crate::error::LiteError;

/// The final fields of each row a block wrote. `None` names a deleted row.
pub(crate) type BlockDocuments = std::collections::BTreeMap<String, Option<HashMap<String, Value>>>;

/// One text query inside a block.
pub(crate) struct BlockSearch<'a> {
    pub(crate) collection: &'a str,
    /// The field whose index the query reads. Empty reads the whole-document index.
    pub(crate) field: &'a str,
    pub(crate) query: &'a str,
    pub(crate) top_k: usize,
    pub(crate) params: &'a TextSearchParams,
    /// When `Some`, only these documents are eligible, staged ones included.
    pub(crate) allowed: Option<&'a HashSet<String>>,
    /// The rows of the collection the block wrote.
    pub(crate) staged: &'a BlockDocuments,
}

/// The surrogate of each document a block read names.
pub(super) struct BlockSurrogates {
    pub(super) by_id: HashMap<String, Surrogate>,
    /// Surrogates no indexed row holds, by the document they stand for.
    pub(super) synthetic: HashMap<u32, String>,
}

impl FtsCollectionManager {
    /// [`Self::search`] inside a block: the index is read through the
    /// block's staged view of the collection.
    pub(crate) fn search_in_block(
        &self,
        search: BlockSearch<'_>,
    ) -> Result<Vec<FtsResult>, LiteError> {
        let BlockSearch {
            collection,
            field,
            query,
            top_k,
            params,
            allowed,
            staged,
        } = search;
        let scratch;
        let index = match self.resolve(collection, field) {
            Ok(Some(index)) => index,
            Err(e @ LiteError::FtsSearch { .. }) => return Err(e),
            // No published row holds text in this index. A staged row that
            // does reads through an empty index with the collection's analyzer.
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
        if top_k == 0 || allowed.is_some_and(HashSet::is_empty) {
            return Ok(Vec::new());
        }
        let surrogates = self.block_surrogates(staged);
        let view = self.staged_view(collection, field, &index, staged, &surrogates)?;
        let prefilter: Option<SurrogateBitmap> = allowed.map(|ids| {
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
        if prefilter.as_ref().is_some_and(SurrogateBitmap::is_empty) {
            return Ok(Vec::new());
        }
        let raw = index
            .idx
            .search_staged(
                0,
                0,
                index.key.scope(),
                FtsSearchParams {
                    query,
                    top_k,
                    fuzzy_enabled: params.fuzzy,
                    mode: fts_mode(params.mode),
                    prefilter: prefilter.as_ref(),
                },
                Some(&view),
            )
            .map_err(|e| super::registry::search_err(collection, e))?;
        raw.into_iter()
            .map(|hit| {
                let doc_id = match surrogates.synthetic.get(&hit.doc_id.0) {
                    Some(id) => id.clone(),
                    None => self.doc_id_of(collection, hit.doc_id)?.to_owned(),
                };
                Ok(FtsResult {
                    doc_id,
                    score: hit.score,
                    fuzzy: hit.fuzzy,
                })
            })
            .collect()
    }

    /// An empty index with the analyzer and fuzzy default of `collection`.
    pub(super) fn scratch_index(&self, collection: &str) -> Result<LiteFtsIndex, LiteError> {
        let index = resident_index(std::sync::Arc::clone(&self.governor));
        let analyzer = self
            .collection_analyzers
            .get(collection)
            .map_or("standard", String::as_str);
        index
            .set_collection_analyzer(0, 0, collection, analyzer)
            .map_err(|error| fts_err(collection, error))?;
        let fuzzy = self
            .collection_fuzzy_defaults
            .get(collection)
            .copied()
            .unwrap_or(false);
        index
            .set_collection_fuzzy(0, 0, collection, fuzzy)
            .map_err(|error| fts_err(collection, error))?;
        Ok(index)
    }

    /// A surrogate for every staged row: its indexed one, or one from the
    /// top of the range that no indexed row holds.
    pub(super) fn block_surrogates(&self, staged: &BlockDocuments) -> BlockSurrogates {
        let mut by_id = HashMap::new();
        let mut synthetic = HashMap::new();
        let mut next = u32::MAX;
        for id in staged.keys() {
            let surrogate = match self.lookup_surrogate(id) {
                Some(surrogate) => surrogate,
                None => {
                    while self.surrogate_to_id.contains_key(&next) {
                        next = next.saturating_sub(1);
                    }
                    synthetic.insert(next, id.clone());
                    let surrogate = Surrogate(next);
                    next = next.saturating_sub(1);
                    surrogate
                }
            };
            by_id.insert(id.clone(), surrogate);
        }
        BlockSurrogates { by_id, synthetic }
    }

    /// The text a staged row holds in the `field` index of `collection`.
    /// Empty when it holds none.
    pub(super) fn staged_text(
        &self,
        collection: &str,
        field: &str,
        fields: &HashMap<String, Value>,
    ) -> String {
        let texts = super::fields::selected_texts(fields, self.declaration_for(collection));
        if field.is_empty() {
            return super::fields::joined_text(&texts);
        }
        texts
            .into_iter()
            .find(|(name, _)| *name == field)
            .map(|(_, text)| text.to_owned())
            .unwrap_or_default()
    }

    /// Whether any staged row holds text in the `field` index of `collection`.
    pub(super) fn stages_text(
        &self,
        collection: &str,
        field: &str,
        staged: &BlockDocuments,
    ) -> bool {
        staged
            .values()
            .flatten()
            .any(|fields| !self.staged_text(collection, field, fields).is_empty())
    }

    /// The block's view of `index`: every staged row hides its indexed
    /// version, and each staged row with text enters with its tokens.
    pub(super) fn staged_view(
        &self,
        collection: &str,
        field: &str,
        index: &Resolved<'_>,
        staged: &BlockDocuments,
        surrogates: &BlockSurrogates,
    ) -> Result<StagedView, LiteError> {
        let mut hidden = SurrogateBitmap::new();
        let mut docs = Vec::new();
        for (id, fields) in staged {
            let Some(&doc_id) = surrogates.by_id.get(id) else {
                continue;
            };
            hidden.insert(doc_id);
            let Some(fields) = fields else {
                continue;
            };
            let text = self.staged_text(collection, field, fields);
            if text.is_empty() {
                continue;
            }
            let tokens = index
                .idx
                .analyze_for_collection(0, 0, collection, &text)
                .map_err(|error| fts_err(collection, error))?;
            docs.push(StagedDoc { doc_id, tokens });
        }
        Ok(StagedView::new(hidden, false, docs))
    }
}
