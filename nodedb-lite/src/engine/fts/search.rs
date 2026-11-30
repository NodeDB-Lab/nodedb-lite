// SPDX-License-Identifier: Apache-2.0

//! Free-function FTS search callable from both `NodeDbLite` and
//! `LiteDataPlaneVisitor` without depending on either concrete type.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use nodedb_types::result::SearchResult;
use nodedb_types::text_search::TextSearchParams;

use crate::engine::crdt::{CrdtEngine, crdt_view_for_collection};
use crate::engine::fts::manager::{BlockDocuments, BlockSearch, CutScope};
use crate::engine::fts::state::FtsState;
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;
use crate::nodedb::lock_ext::LockExt;

/// One BM25 text query.
pub(crate) struct TextSearchRequest<'a> {
    pub collection: &'a str,
    /// Field whose index the query runs against. Empty searches the
    /// whole-document index, which covers every string field.
    pub field: &'a str,
    pub query: &'a str,
    pub top_k: usize,
    pub params: &'a TextSearchParams,
    /// When `Some`, only documents whose string ID is in the set are returned.
    pub allowed_ids: Option<&'a HashSet<String>>,
}

/// Run a BM25 text query against the in-memory FTS index and hydrate each
/// hit with the document's fields from CRDT storage.
///
/// The FTS score is converted to a `distance` in `[0.0, 1.0]` via
/// `1.0 - min(score / 20.0, 1.0)` so callers can rank text and vector hits
/// on the same axis (lower = better).
///
/// With `allowed_ids`, the filter is applied after an over-fetch (8×
/// multiplier) so that haystack-scoped queries surface the full relevant
/// candidate set even when relevant documents rank lower than the global
/// top-k.
///
/// A collection nothing was text-indexed in returns an empty list, as does a
/// query no document matches. Fails with [`LiteError::TextIndexMissing`] when
/// the collection has text-indexed documents but none under the named field,
/// and with the read error when the index read fails.
pub(crate) fn run_text_search(
    fts_state: &Arc<FtsState>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    req: TextSearchRequest<'_>,
) -> Result<Vec<SearchResult>, LiteError> {
    let crdt_view = crdt_view_for_collection(crdt, req.collection)?;
    let mut hits = text_search_hits(fts_state, &req)?;
    for hit in &mut hits {
        hit.metadata = crdt_view
            .read(req.collection, &hit.id)
            .map(|value| loro_value_to_document(&hit.id, &value).map(|doc| doc.fields))
            .transpose()?
            .unwrap_or_default();
    }
    Ok(hits)
}

/// Fetch postings without guessing the source engine that owns their bodies.
pub(crate) fn text_search_hits(
    fts_state: &FtsState,
    req: &TextSearchRequest<'_>,
) -> Result<Vec<SearchResult>, LiteError> {
    let mgr = fts_state.manager.lock_or_recover();
    let raw = match req.allowed_ids {
        Some(ids) => mgr.search_with_allowed(
            req.collection,
            req.field,
            req.query,
            req.top_k,
            req.params,
            ids,
        )?,
        None => mgr.search(req.collection, req.field, req.query, req.top_k, req.params)?,
    };
    Ok(raw
        .into_iter()
        .map(|hit| SearchResult {
            id: hit.doc_id,
            node_id: None,
            distance: score_distance(hit.score),
            metadata: HashMap::new(),
        })
        .collect())
}

/// [`run_text_search`] inside a transaction block that wrote `staged`, the
/// rows of `req.collection` it staged. The index is read through the block's
/// staged view. A staged hit takes its fields from its staged row.
pub(crate) fn run_text_search_staged(
    fts_state: &Arc<FtsState>,
    crdt: &Arc<Mutex<CrdtEngine>>,
    req: TextSearchRequest<'_>,
    staged: &BlockDocuments,
) -> Result<Vec<SearchResult>, LiteError> {
    let crdt_view = crdt_view_for_collection(crdt, req.collection)?;
    let raw = fts_state
        .manager
        .lock_or_recover()
        .search_in_block(BlockSearch {
            collection: req.collection,
            field: req.field,
            query: req.query,
            top_k: req.top_k,
            params: req.params,
            allowed: req.allowed_ids,
            staged,
        })?;
    raw.into_iter()
        .map(|hit| {
            let metadata = match staged.get(&hit.doc_id) {
                Some(fields) => fields.clone().unwrap_or_default(),
                None => crdt_view
                    .read(req.collection, &hit.doc_id)
                    .map(|value| loro_value_to_document(&hit.doc_id, &value).map(|doc| doc.fields))
                    .transpose()?
                    .unwrap_or_default(),
            };
            Ok(SearchResult {
                id: hit.doc_id,
                node_id: None,
                distance: score_distance(hit.score),
                metadata,
            })
        })
        .collect()
}

/// [`run_text_search`] at the cut `cut`, through the `field` index's cut
/// view. A hit carries no metadata: the caller reads bodies at the cut.
pub(crate) fn run_text_search_at(
    fts_state: &FtsState,
    collection: &str,
    field: &str,
    query: &str,
    top_k: usize,
    cut: CutScope<'_>,
) -> Result<Vec<SearchResult>, LiteError> {
    let raw = fts_state
        .manager
        .lock_or_recover()
        .search_at(collection, field, query, top_k, cut)?;
    Ok(raw
        .into_iter()
        .map(|r| SearchResult {
            id: r.doc_id,
            node_id: None,
            distance: score_distance(r.score),
            metadata: HashMap::new(),
        })
        .collect())
}

/// BM25 score at which a hit reaches distance `0.0`.
const SCORE_AT_ZERO_DISTANCE: f32 = 20.0;

/// The distance in `[0.0, 1.0]` of a BM25 `score`. Lower is better.
fn score_distance(score: f32) -> f32 {
    1.0 - (score / SCORE_AT_ZERO_DISTANCE).min(1.0)
}
