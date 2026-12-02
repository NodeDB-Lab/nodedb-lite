// SPDX-License-Identifier: Apache-2.0

//! Vector search at a past system-time cut.
//!
//! A search at ordinal `at` admits the node of each document visible at
//! `at`. It hides the live nodes inserted after `at` and revives the ended
//! nodes still visible there, through the shared [`NodeFilter`]. Each
//! candidate's body comes from the document history at the same cut, and
//! the metadata filter runs on that body. A candidate with no live body at
//! the cut is no hit. The window doubles until `k` hits pass or the index
//! holds no further candidate.
//!
//! The rerank at a cut scores every candidate with its exact FP32 vector:
//! a codec sidecar holds codes for live nodes only.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::result::SearchResult;
use nodedb_types::value::Value;
use nodedb_vector::NodeFilter;
use nodedb_vector::rerank::{Candidate, IndexShape, recall_scale, validate_options};

use crate::engine::vector::VectorState;
use crate::engine::vector::spans::CutSets;
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::query::search_cut::body_at;
use crate::storage::engine::StorageEngine;

use super::filter::RowFields;
use super::run::{AnnTuning, SearchFilter, VectorSearchRequest};

/// One ranked candidate: its document id and exact distance.
type RankedDoc = (String, f32);

/// Run `request` at ordinal `at`. The result shape matches
/// [`super::run_vector_search`]. A strict row's body comes from the strict
/// engine the query engine attached to `vector_state`.
///
/// Fails when the query width differs from the index width, when the ANN
/// options are invalid, or when a body read fails.
pub(crate) async fn run_vector_search_at<S: StorageEngine>(
    vector_state: &Arc<VectorState<S>>,
    request: VectorSearchRequest<'_>,
    mut at: i64,
) -> Result<Vec<SearchResult>, LiteError> {
    if let Some(pin) = crate::storage::snapshot_scope::scoped_pin() {
        pin.check_collection(request.collection)?;
        at = at.min(pin.cut().ordinal);
    }
    let VectorSearchRequest {
        index_key,
        collection,
        query,
        k,
        filter:
            SearchFilter {
                metadata,
                exclude_fields,
                prefilter_bitmap,
                native_fields: _,
            },
        tuning:
            AnnTuning {
                options,
                metric,
                ef_search,
            },
        skip_payload_fetch,
    } = request;
    if k == 0 {
        return Ok(Vec::new());
    }
    let opts = options.cloned().unwrap_or_default();
    let collection_quant = vector_state
        .per_index_config
        .lock_or_recover()
        .get(index_key)
        .map_or(nodedb_types::VectorQuantization::None, |c| c.quantization);
    validate_options(&opts, IndexShape::SingleVector, collection_quant).map_err(|e| {
        LiteError::BadRequest {
            detail: e.to_string(),
        }
    })?;
    let (scaled_ef, oversample) = recall_scale(
        opts.target_recall,
        vector_state.search_ef,
        opts.oversample.unwrap_or(1).max(1),
    )
    .map_err(|e| LiteError::BadRequest {
        detail: e.to_string(),
    })?;
    let ef = opts.ef_search_override.or(ef_search).unwrap_or(scaled_ef);
    let exact = nodedb_types::VectorAnnOptions {
        quantization: None,
        ..opts
    };
    let widen = if metadata.is_some() { 3 } else { 1 };
    let mut fetch_k = k
        .saturating_mul(usize::from(oversample.max(1)))
        .saturating_mul(widen);

    let mut bodies: HashMap<String, Option<HashMap<String, Value>>> = HashMap::new();
    loop {
        let (ranked, exhausted) = {
            let indices =
                crate::engine::vector::resident::lock_resident(vector_state, index_key).await?;
            let Some(index) = indices.get(index_key) else {
                return Ok(Vec::new());
            };
            nodedb_vector::error::check_dim(index.dim(), query.len()).map_err(LiteError::from)?;
            let ids = vector_state.vector_id_map.lock_or_recover();
            let ids = ids.index(index_key);
            let spans = vector_state.node_spans.lock_or_recover();
            let spans = spans.index(index_key);
            let sets = spans
                .map(|s| s.cut_sets(at))
                .unwrap_or_else(CutSets::default);
            let admit = NodeFilter {
                allow: prefilter_bitmap,
                hide: Some(&sets.hide),
                revive: Some(&sets.revive),
            };
            let hits = index
                .search_admitting(query, fetch_k, ef.max(fetch_k), &admit, 0)
                .map_err(LiteError::from)?;
            let exhausted = hits.len() < fetch_k;
            let candidates: Vec<Candidate> = hits
                .into_iter()
                .map(|r| Candidate {
                    id: r.id,
                    index_distance: r.distance,
                })
                .collect();
            let ranked = super::rerank::rank_candidates(
                index, candidates, query, metric, fetch_k, &exact, None,
            )?;
            let docs: Vec<RankedDoc> = ranked
                .into_iter()
                .filter_map(|r| {
                    let doc = ids
                        .and_then(|m| m.doc_id(r.id))
                        .or_else(|| spans.and_then(|s| s.ended_doc(r.id)))?;
                    Some((doc.to_owned(), r.distance))
                })
                .collect();
            (docs, exhausted)
        };

        let mut results = Vec::with_capacity(k);
        for (doc_id, distance) in ranked {
            if !bodies.contains_key(&doc_id) {
                let strict = vector_state.strict.get().map(Arc::as_ref);
                let body = body_at(&*vector_state.storage, strict, collection, &doc_id, at).await?;
                bodies.insert(doc_id.clone(), body);
            }
            let Some(Some(fields)) = bodies.get(&doc_id) else {
                continue;
            };
            let fields = RowFields::Borrowed {
                fields,
                exclude: exclude_fields,
            };
            if let Some(f) = metadata
                && !fields.matches(f)
            {
                continue;
            }
            results.push(SearchResult {
                id: doc_id,
                node_id: None,
                distance,
                metadata: if skip_payload_fetch {
                    HashMap::new()
                } else {
                    fields.into_owned()
                },
            });
            if results.len() == k {
                break;
            }
        }
        if results.len() == k || exhausted {
            return Ok(results);
        }
        fetch_k = fetch_k.saturating_mul(2);
    }
}
