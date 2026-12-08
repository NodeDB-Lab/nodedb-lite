// SPDX-License-Identifier: Apache-2.0
//! Sparse inverted-index arms of `VectorOp`: insert, search, delete.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use nodedb_types::{SparseVector, SystemTimeScope};

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::engine::sparse_vector::index::SparseHit;
use crate::engine::sparse_vector::mutation::SparseStep;
use crate::error::LiteError;
use crate::nodedb::convert::loro_value_to_document;
use crate::nodedb::lock_ext::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::query::search_cut::search_cut;
use crate::query::sparse_writes::write_sparse_admitted;
use crate::query::text_index::{NativeRow, native_rows, publish_native_ids};
use crate::storage::engine::StorageEngine;

use super::adapter::LitePhysicalFut;

/// Insert a sparse vector as one durable sparse write. With no `permit`
/// the write waits for write admission.
pub(super) fn sparse_insert<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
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
    Ok(Box::pin(async move {
        let step = SparseStep::insert(&collection, &field_name, &doc_id, vector);
        write_sparse_admitted(engine, permit, step).await?;
        Ok(affected(1))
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
    /// RLS and permission-tree filters as a zerompk `Vec<ScanFilter>`.
    pub rls_filters: Vec<u8>,
    pub system_time: SystemTimeScope,
}

/// Rank the `top_k` highest-scoring documents that pass RLS and the residual filter.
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
        rls_filters,
        system_time,
    } = params;
    let query = SparseVector::from_entries(query_entries).map_err(|e| LiteError::BadRequest {
        detail: format!("SparseSearch: {e}"),
    })?;
    let rls = decode_scan_filters(&rls_filters)?;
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
        let scoped = crate::storage::snapshot_scope::scoped_pin();
        if let Some(pin) = &scoped {
            pin.check_collection(&collection)?;
        }
        let rank = |k: usize| {
            let manager = sparse_state.manager.lock_or_recover();
            match &scoped {
                Some(pin) => {
                    manager.search_at(&collection, &field_name, &query, k, pin.cut().ordinal)
                }
                None => manager.search(&collection, &field_name, &query, k),
            }
        };
        let hits = if rls.is_empty() && residual.is_empty() {
            rank(top_k)
        } else {
            filtered_window(engine, &collection, &rls, &residual, top_k, rank).await?
        };
        // A strict or columnar row answers its primary-key id.
        let (mut ids, scores): (Vec<String>, Vec<f32>) =
            hits.into_iter().map(|hit| (hit.doc_id, hit.score)).unzip();
        publish_native_ids(engine, &collection, &mut ids).await?;
        let rows: Vec<Vec<Value>> = ids
            .into_iter()
            .zip(scores)
            .map(|(id, score)| vec![Value::String(id), Value::Float(f64::from(score))])
            .collect();
        Ok(QueryResult {
            columns: vec!["id".to_string(), "score".to_string()],
            rows,
            rows_affected: 0,
            command: None,
        })
    }))
}

/// The `top_k` highest-scoring hits whose rows pass `rls` (fail-closed) then `residual`.
/// `rank(k)` returns the `k` best candidates, best first. The window starts at
/// `max(2 * top_k, 20)` and doubles until `top_k` pass or `rank` returns
/// fewer candidates than asked for.
///
/// A strict or columnar hit is judged by its stored row, with its
/// primary-key id. A schemaless hit is judged by its document.
async fn filtered_window<S, R>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    rls: &[ScanFilter],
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
        let rows = hit_rows(engine, collection, &ranked).await?;
        let mut kept = Vec::with_capacity(top_k);
        for (hit, row) in ranked.into_iter().zip(rows) {
            let Some(row) = row else {
                continue;
            };
            if ScanFilter::rls_then_where_value(rls, residual, &Value::Object(row), &crs)? {
                kept.push(hit);
                if kept.len() == top_k {
                    break;
                }
            }
        }
        if kept.len() == top_k || exhausted {
            return Ok(kept);
        }
        fetch_k = fetch_k.saturating_mul(2);
    }
}

/// The fields of the row each hit names, with its public `id`, in order.
/// `None` stands in place of a hit with no row.
async fn hit_rows<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    hits: &[SparseHit],
) -> Result<Vec<Option<HashMap<String, Value>>>, LiteError> {
    let ids: Vec<String> = hits.iter().map(|hit| hit.doc_id.clone()).collect();
    if let Some(rows) = native_rows(engine, collection, &ids).await? {
        return Ok(rows
            .into_iter()
            .map(|row| {
                row.map(|NativeRow { id, mut fields }| {
                    fields.entry("id".to_string()).or_insert(Value::String(id));
                    fields
                })
            })
            .collect());
    }
    let crdt = crate::engine::crdt::crdt_view_for_collection(&engine.crdt, collection)?;
    ids.iter()
        .map(|id| {
            let Some(row) = crdt.read(collection, id) else {
                return Ok(None);
            };
            let mut fields = loro_value_to_document(id, &row)?.fields;
            fields
                .entry("id".to_string())
                .or_insert_with(|| Value::String(id.clone()));
            Ok(Some(fields))
        })
        .collect()
}

/// The first window of a filtered sparse search, as Origin's.
const MIN_FILTERED_WINDOW: usize = 20;

/// Delete a document from one sparse index as one durable sparse write.
/// With no `permit` the write waits for write admission. Affects one row
/// when the index held the document.
pub(super) fn sparse_delete<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a TextMutationPermit>,
    collection: String,
    field_name: String,
    doc_id: String,
) -> LitePhysicalFut<'a>
where
    S: StorageEngine + 'a,
{
    Box::pin(async move {
        let step = SparseStep::delete(&collection, &field_name, &doc_id);
        let removed = write_sparse_admitted(engine, permit, step).await?;
        Ok(affected(u64::from(removed)))
    })
}

fn affected(rows_affected: u64) -> QueryResult {
    QueryResult {
        columns: Vec::new(),
        rows: Vec::new(),
        rows_affected,
        command: None,
    }
}
