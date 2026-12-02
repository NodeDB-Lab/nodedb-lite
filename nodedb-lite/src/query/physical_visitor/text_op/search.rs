// SPDX-License-Identifier: Apache-2.0

//! Text reads: ranked BM25 search and phrase search.
//!
//! The residual filters and RLS filters restrict the candidates before
//! ranking, so `top_k` counts only admitted rows. Each hit carries `id`,
//! `score`, and one column per score spec. A read at a system-time cut
//! admits the document bodies at the cut and reads each index through its
//! cut view.

use std::sync::Arc;

use nodedb_physical::physical_plan::TextScoreSpec;
use nodedb_types::SystemTimeScope;
use nodedb_types::result::QueryResult;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use crate::engine::fts::manager::{BlockPhrase, CutScope};
use crate::engine::fts::{
    TextSearchRequest, run_text_search, run_text_search_at, run_text_search_staged,
};
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::query::search_cut::search_cut;
use crate::storage::engine::StorageEngine;

use super::super::adapter::LitePhysicalFut;
use super::block::{admitted_staged, scoped_documents};
use super::public_ids::PublicIds;
use super::rows::{TextRowGate, admitted_at, admitted_current, is_eligible};
use super::scores::ScoreColumns;

/// `TextOp::Search` inputs.
pub(super) struct SearchArgs<'o> {
    pub collection: &'o str,
    /// Field index the query reads. Empty reads the whole-document index.
    pub field: &'o str,
    pub query: &'o str,
    pub top_k: usize,
    pub params: TextSearchParams,
    pub filters: &'o [u8],
    pub rls_filters: &'o [u8],
    pub scores: &'o [TextScoreSpec],
    /// The system time the search reads at.
    pub system_time: SystemTimeScope,
}

/// `TextOp::PhraseSearch` inputs.
pub(super) struct PhraseArgs<'o> {
    pub collection: &'o str,
    /// Field index the phrase reads. Empty reads the whole-document index.
    pub field: &'o str,
    pub terms: &'o [String],
    pub top_k: usize,
    pub filters: &'o [u8],
    pub rls_filters: &'o [u8],
    pub scores: &'o [TextScoreSpec],
    /// The system time the search reads at.
    pub system_time: SystemTimeScope,
}

/// The name of a text search in error text.
const TEXT_SEARCH: &str = "text search";

/// The name of a phrase search in error text.
const PHRASE_SEARCH: &str = "phrase search";

/// `id` + `score` + score-column rows, in hit order.
fn hit_result(hits: Vec<(String, f64)>, scores: &ScoreColumns) -> QueryResult {
    let mut columns = vec!["id".to_string(), "score".to_string()];
    columns.extend(scores.aliases());
    let rows = hits
        .into_iter()
        .map(|(id, score)| {
            let score_values = scores.values(&id);
            let mut row = Vec::with_capacity(2 + score_values.len());
            row.push(Value::String(id));
            row.push(Value::Float(score));
            row.extend(score_values);
            row
        })
        .collect();
    QueryResult {
        columns,
        rows,
        rows_affected: 0,
        command: None,
    }
}

/// `TextOp::Search`: ranked BM25 hits among the admitted rows.
pub(super) fn text_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: SearchArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let gate = TextRowGate::new(args.filters, args.rls_filters)?;
    let collection = args.collection.to_owned();
    let field = args.field.to_owned();
    let query = args.query.to_owned();
    let top_k = args.top_k;
    let params = args.params;
    let specs = args.scores.to_vec();
    let system_time = args.system_time;
    let fts_state = Arc::clone(&engine.fts_state);
    let crdt = Arc::clone(&engine.crdt);
    Ok(Box::pin(async move {
        let cut = search_cut(engine, TEXT_SEARCH, &collection, system_time).await?;
        let public = PublicIds::of(engine, &collection, cut).await?;
        let (results, scores) = match cut {
            None => {
                let mut admitted = admitted_current(engine, &collection, &gate).await?;
                // Inside a block that wrote the collection, the index is read
                // through the block's staged rows.
                let staged = scoped_documents(engine, &collection).await?;
                if let Some(staged) = &staged {
                    admitted = admitted_staged(admitted, staged, &gate, &engine.crs_context())?;
                }
                let request = TextSearchRequest {
                    collection: &collection,
                    field: &field,
                    query: &query,
                    top_k,
                    params: &params,
                    allowed_ids: admitted.as_ref(),
                };
                let results = match &staged {
                    Some(staged) => run_text_search_staged(&fts_state, &crdt, request, staged)?,
                    None => run_text_search(&fts_state, &crdt, request)?,
                };
                let scores = ScoreColumns::compute(
                    &fts_state,
                    &collection,
                    &specs,
                    admitted.as_ref(),
                    staged.as_ref(),
                )?;
                (results, scores)
            }
            Some(at) => {
                let admitted = admitted_at(engine, &collection, &gate, at).await?;
                let cut = CutScope {
                    params: &params,
                    allowed: Some(&admitted),
                    at,
                };
                let results =
                    run_text_search_at(&fts_state, &collection, &field, &query, top_k, cut)?;
                let scores =
                    ScoreColumns::compute_at(&fts_state, &collection, &specs, &admitted, at)?;
                (results, scores)
            }
        };
        public.publish(hit_result(
            results
                .into_iter()
                .map(|r| (r.id, f64::from(1.0 - r.distance)))
                .collect(),
            &scores,
        ))
    }))
}

/// `TextOp::PhraseSearch`: admitted documents holding the terms
/// consecutively, best first.
pub(super) fn phrase_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: PhraseArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let gate = TextRowGate::new(args.filters, args.rls_filters)?;
    let collection = args.collection.to_owned();
    let field = args.field.to_owned();
    let terms = args.terms.to_vec();
    let top_k = args.top_k;
    let specs = args.scores.to_vec();
    let system_time = args.system_time;
    let fts_state = Arc::clone(&engine.fts_state);
    Ok(Box::pin(async move {
        let params = TextSearchParams::default();
        let hit = |r: crate::engine::fts::manager::FtsResult| (r.doc_id, f64::from(r.score));
        let cut = search_cut(engine, PHRASE_SEARCH, &collection, system_time).await?;
        let public = PublicIds::of(engine, &collection, cut).await?;
        match cut {
            None => {
                let mut admitted = admitted_current(engine, &collection, &gate).await?;
                // Inside a block that wrote the collection, the phrase reads
                // the index through the block's staged rows.
                let staged = scoped_documents(engine, &collection).await?;
                if let Some(staged) = &staged {
                    admitted = admitted_staged(admitted, staged, &gate, &engine.crs_context())?;
                }
                // Every phrase match is ranked, so the admitted ones are kept
                // before `top_k` applies.
                let mut hits: Vec<(String, f64)> = {
                    let manager = fts_state.manager.lock_or_recover();
                    let matched = match &staged {
                        Some(staged) => manager.phrase_search_in_block(BlockPhrase {
                            collection: &collection,
                            field: &field,
                            terms: &terms,
                            top_k: usize::MAX,
                            params: &params,
                            allowed: admitted.as_ref(),
                            staged,
                        })?,
                        None => manager.phrase_search(
                            &collection,
                            &field,
                            &terms,
                            usize::MAX,
                            &params,
                        )?,
                    };
                    matched
                        .into_iter()
                        .filter(|r| is_eligible(admitted.as_ref(), &r.doc_id))
                        .map(hit)
                        .collect()
                };
                hits.truncate(top_k);
                let scores = ScoreColumns::compute(
                    &fts_state,
                    &collection,
                    &specs,
                    admitted.as_ref(),
                    staged.as_ref(),
                )?;
                public.publish(hit_result(hits, &scores))
            }
            Some(at) => {
                let admitted = admitted_at(engine, &collection, &gate, at).await?;
                let cut = CutScope {
                    params: &params,
                    allowed: Some(&admitted),
                    at,
                };
                let hits: Vec<(String, f64)> = fts_state
                    .manager
                    .lock_or_recover()
                    .phrase_search_at(&collection, &field, &terms, top_k, cut)?
                    .into_iter()
                    .map(hit)
                    .collect();
                let scores =
                    ScoreColumns::compute_at(&fts_state, &collection, &specs, &admitted, at)?;
                public.publish(hit_result(hits, &scores))
            }
        }
    }))
}
