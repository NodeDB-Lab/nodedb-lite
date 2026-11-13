// SPDX-License-Identifier: Apache-2.0
//! Sparse inverted-index arms of `VectorOp`: insert, search, delete.

use std::sync::Arc;

use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::{SparseVector, SystemTimeScope};

use crate::engine::sparse_vector::index::SparseHit;
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;
use crate::nodedb::lock_ext::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::query::search_cut::search_cut;
use crate::storage::engine::StorageEngine;

use super::adapter::LitePhysicalFut;

pub(super) fn sparse_insert<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    collection: String,
    field_name: String,
    doc_id: String,
    entries: Vec<(u32, f32)>,
) -> Result<LitePhysicalFut<'a>, LiteError>
where
    S: StorageEngine + 'a,
{
    let vector = SparseVector::from_entries(entries).map_err(|e| LiteError::BadRequest {
        detail: format!("SparseInsert: {e}"),
    })?;
    let sparse_state = Arc::clone(&engine.sparse_state);
    Ok(Box::pin(async move {
        sparse_state.manager.lock_or_recover().index_document(
            &collection,
            &field_name,
            &doc_id,
            &vector,
        );
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: 1,
            command: None,
        })
    }))
}

/// The inputs of a sparse search.
pub(super) struct SparseSearchParams {
    pub collection: String,
    pub field_name: String,
    pub query_entries: Vec<(u32, f32)>,
    pub top_k: usize,
    /// The statement's residual `WHERE` as a zerompk `Vec<ScanFilter>`.
    pub filters: Vec<u8>,
    pub system_time: SystemTimeScope,
}

/// Rank the `top_k` highest-scoring documents that pass the residual filter.
///
/// With a filter the window doubles until `top_k` hits pass or the index
/// holds no further candidate, as Origin's sparse search widens. The sparse
/// index keeps no history, so a read at a cut answers
/// `LiteError::Unsupported`.
pub(super) fn sparse_search<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    params: SparseSearchParams,
) -> Result<LitePhysicalFut<'a>, LiteError>
where
    S: StorageEngine + 'a,
{
    let SparseSearchParams {
        collection,
        field_name,
        query_entries,
        top_k,
        filters,
        system_time,
    } = params;
    let query = SparseVector::from_entries(query_entries).map_err(|e| LiteError::BadRequest {
        detail: format!("SparseSearch: {e}"),
    })?;
    let residual = decode_scan_filters(&filters)?;
    let sparse_state = Arc::clone(&engine.sparse_state);
    Ok(Box::pin(async move {
        if search_cut(engine, "sparse search", &collection, system_time)
            .await?
            .is_some()
        {
            return Err(LiteError::Unsupported {
                detail: format!(
                    "sparse search on '{collection}' at {system_time:?}: Lite's sparse index \
                     keeps no history"
                ),
            });
        }
        let rank = |k: usize| {
            sparse_state
                .manager
                .lock_or_recover()
                .search(&collection, &field_name, &query, k)
        };
        let hits = if residual.is_empty() {
            rank(top_k)
        } else {
            filtered_window(engine, &collection, &residual, top_k, rank)?
        };
        let rows: Vec<Vec<Value>> = hits
            .into_iter()
            .map(|h| vec![Value::String(h.doc_id), Value::Float(h.score as f64)])
            .collect();
        Ok(QueryResult {
            columns: vec!["id".to_string(), "score".to_string()],
            rows,
            rows_affected: 0,
            command: None,
        })
    }))
}

/// The `top_k` highest-scoring hits whose rows pass `residual`. `rank(k)`
/// returns the `k` best candidates, best first. The window starts at
/// `max(2 * top_k, 20)` and doubles until `top_k` pass or `rank` returns
/// fewer candidates than asked for.
fn filtered_window<S, R>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    residual: &[ScanFilter],
    top_k: usize,
    rank: R,
) -> Result<Vec<SparseHit>, LiteError>
where
    S: StorageEngine,
    R: Fn(usize) -> Vec<SparseHit>,
{
    let crs = engine.crs_context();
    let mut fetch_k = top_k.saturating_mul(2).max(MIN_FILTERED_WINDOW);
    loop {
        let ranked = rank(fetch_k);
        let exhausted = ranked.len() < fetch_k;
        let mut kept = Vec::with_capacity(top_k);
        {
            let crdt = engine.crdt.lock_or_recover();
            for hit in ranked {
                let Some(row) = crdt.read(collection, &hit.doc_id) else {
                    continue;
                };
                let mut fields = loro_value_to_document(&hit.doc_id, &row)?.fields;
                fields
                    .entry("id".to_string())
                    .or_insert_with(|| Value::String(hit.doc_id.clone()));
                if ScanFilter::all_match_value(residual, &Value::Object(fields), &crs)? {
                    kept.push(hit);
                    if kept.len() == top_k {
                        break;
                    }
                }
            }
        }
        if kept.len() == top_k || exhausted {
            return Ok(kept);
        }
        fetch_k = fetch_k.saturating_mul(2);
    }
}

/// The first window of a filtered sparse search, as Origin's.
const MIN_FILTERED_WINDOW: usize = 20;

pub(super) fn sparse_delete<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    collection: String,
    field_name: String,
    doc_id: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    let sparse_state = Arc::clone(&engine.sparse_state);
    Box::pin(async move {
        let removed = sparse_state.manager.lock_or_recover().remove_document(
            &collection,
            &field_name,
            &doc_id,
        );
        Ok(QueryResult {
            columns: Vec::new(),
            rows: Vec::new(),
            rows_affected: u64::from(removed),
            command: None,
        })
    })
}
