// SPDX-License-Identifier: Apache-2.0
//! Dispatch logic for every `VectorOp` variant on the Lite executor.
//!
//! Variants that Lite can serve are wired to helpers in `vector_write`,
//! `vector_direct`, and `vector_sparse`; variants that require Origin-only
//! infrastructure return `LiteError::BadRequest` with a precise
//! architectural-mismatch message.
//! No `_ =>` catchall — match is exhaustive over every variant.

use crate::engine::vector::VectorIndexKey;
use std::sync::Arc;

use nodedb_physical::physical_plan::VectorOp;
use nodedb_query::scan_filter::ScanFilter;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

use crate::engine::vector::search::{
    AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search, run_vector_search_at,
};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::payload_filter::payload_atoms_to_metadata;
use crate::query::scan_filter_convert::decode_scan_filters;
use crate::query::search_cut::search_cut;
use crate::storage::engine::StorageEngine;

use crate::query::physical_visitor::adapter::LitePhysicalFut;
use crate::query::physical_visitor::vector_index::{
    vector_drop_index, vector_query_stats, vector_set_params,
};
use crate::query::physical_visitor::vector_write::{
    vector_delete_by_id, vector_delete_by_surrogate, vector_insert,
};
/// Entry point called by `LiteDataPlaneVisitor::vector()`.
pub(in crate::query::physical_visitor) fn execute_vector_op<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    op: &VectorOp,
) -> Result<LitePhysicalFut<'a>, LiteError>
where
    S: StorageEngine + 'a,
{
    execute_vector_op_admitted(engine, None, op)
}

pub(in crate::query::physical_visitor) fn execute_vector_op_admitted<'a, S>(
    engine: &'a LiteQueryEngine<S>,
    permit: Option<&'a crate::engine::fts::coordinator::TextMutationPermit>,
    op: &VectorOp,
) -> Result<LitePhysicalFut<'a>, LiteError>
where
    S: StorageEngine + 'a,
{
    match op {
        // ── A. Wired ─────────────────────────────────────────────────────────
        VectorOp::Search {
            collection,
            field_name,
            query_vector,
            top_k,
            ef_search,
            rls_filters,
            filters,
            metric,
            skip_payload_fetch,
            payload_filters,
            system_time,
            ..
        } => {
            let system_time = *system_time;
            let index_key = VectorIndexKey::new(collection.as_str(), field_name);
            let collection = collection.clone();
            let query = query_vector.clone();
            let k = *top_k;
            let ef = *ef_search;
            let metric = *metric;
            let rls = decode_scan_filters(rls_filters)?;
            let residual = decode_scan_filters(filters)?;
            let has_scan_filters = !rls.is_empty() || !residual.is_empty();
            // RLS and residual WHERE require payload rows regardless of projection.
            let skip_payload_fetch = *skip_payload_fetch && !has_scan_filters;
            // Lite has no payload bitmap index: the atoms are evaluated
            // against each candidate's stored payload row instead.
            let metadata_filter = payload_atoms_to_metadata(payload_filters)?;
            let vector_state = Arc::clone(&engine.vector_state);
            let crdt = Arc::clone(&engine.crdt);
            Ok(Box::pin(async move {
                let cut =
                    search_cut(engine, "vector search", collection.as_str(), system_time).await?;
                // A current filtered search judges a strict or columnar row by
                // its stored fields. A search at a cut reads each body there.
                let native = match (metadata_filter.is_some() || has_scan_filters, cut) {
                    (true, None) => {
                        crate::query::text_index::native_index_fields(
                            engine,
                            &index_key,
                            collection.as_str(),
                        )
                        .await?
                    }
                    _ => None,
                };
                let mut fetch_k = match (k, has_scan_filters) {
                    (Some(k), true) => k.saturating_mul(2).max(20),
                    (Some(k), false) => k,
                    (None, _) => 1024,
                };
                let results = loop {
                    let request = VectorSearchRequest {
                        index_key: &index_key,
                        collection: collection.as_str(),
                        query: &query,
                        k: fetch_k,
                        filter: SearchFilter {
                            metadata: metadata_filter.as_ref(),
                            native_fields: native.as_ref(),
                            ..SearchFilter::default()
                        },
                        tuning: AnnTuning {
                            metric,
                            ef_search: Some(ef),
                            ..AnnTuning::default()
                        },
                        skip_payload_fetch,
                    };
                    let hits = match cut {
                        Some(at) => run_vector_search_at(&vector_state, request, at).await?,
                        None => run_vector_search(&vector_state, &crdt, request)
                            .await
                            .map_err(|e| LiteError::Query(e.to_string()))?,
                    };
                    let exhausted = hits.len() < fetch_k || fetch_k == usize::MAX;
                    if !has_scan_filters {
                        if k.is_some() || exhausted {
                            break hits;
                        }
                        fetch_k = fetch_k.saturating_mul(2);
                        continue;
                    }
                    let crs = engine.crs_context();
                    let mut kept =
                        Vec::with_capacity(k.map_or(hits.len(), |limit| limit.min(hits.len())));
                    for mut hit in hits {
                        hit.metadata
                            .entry("id".to_string())
                            .or_insert_with(|| Value::String(hit.id.clone()));
                        let doc = Value::Object(std::mem::take(&mut hit.metadata));
                        if ScanFilter::rls_then_where_value(&rls, &residual, &doc, &crs)? {
                            kept.push(hit);
                            if k.is_some_and(|limit| kept.len() == limit) {
                                break;
                            }
                        }
                    }
                    if k.is_some_and(|limit| kept.len() == limit) || exhausted {
                        break kept;
                    }
                    fetch_k = fetch_k.saturating_mul(2);
                };

                // A strict or columnar row answers its primary-key id.
                let (mut ids, distances): (Vec<String>, Vec<f32>) =
                    results.into_iter().map(|r| (r.id, r.distance)).unzip();
                crate::query::text_index::publish_native_ids(engine, collection.as_str(), &mut ids)
                    .await?;
                let columns = vec!["id".to_string(), "distance".to_string()];
                let rows: Vec<Vec<Value>> = ids
                    .into_iter()
                    .zip(distances)
                    .map(|(id, distance)| {
                        vec![Value::String(id), Value::Float(f64::from(distance))]
                    })
                    .collect();
                Ok(QueryResult {
                    columns,
                    rows,
                    rows_affected: 0,
                    command: None,
                })
            }))
        }

        VectorOp::Insert {
            collection,
            vector,
            dim,
            field_name,
            surrogate,
            pk_bytes: _,
            provenance: _,
        } => {
            if vector.len() != *dim {
                return Err(LiteError::BadRequest {
                    detail: format!(
                        "Insert: declared dim={} but embedding has {} elements",
                        dim,
                        vector.len()
                    ),
                });
            }
            Ok(vector_insert(
                engine,
                permit,
                collection.as_str().to_string(),
                vector.clone(),
                field_name.clone(),
                surrogate.to_string(),
            ))
        }

        VectorOp::Delete {
            collection,
            vector_id,
        } => Ok(vector_delete_by_id(
            engine,
            permit,
            collection.as_str().to_string(),
            *vector_id,
        )),

        VectorOp::DeleteBySurrogate {
            collection,
            surrogate,
            field_name,
            provenance: _,
        } => Ok(vector_delete_by_surrogate(
            engine,
            permit,
            collection.as_str().to_string(),
            *surrogate,
            field_name.clone(),
        )),

        // ── B. Wired with config write ────────────────────────────────────────
        VectorOp::SetParams {
            collection,
            field_name,
            dim,
            m,
            ef_construction,
            metric,
            // index_type, pq_m, ivf_cells, ivf_nprobe: no Lite counterpart.
            ..
        } => {
            let index_key = VectorIndexKey::new(collection.as_str(), field_name);
            vector_set_params(
                engine,
                permit,
                index_key,
                *dim,
                *m,
                *ef_construction,
                metric.clone(),
            )
        }

        VectorOp::DropIndex {
            collection,
            field_name,
        } => {
            let index_key = VectorIndexKey::new(collection.as_str(), field_name);
            vector_drop_index(engine, permit, index_key)
        }

        VectorOp::DirectUpsert { .. }
        | VectorOp::DirectInsert { .. }
        | VectorOp::DirectInsertIfAbsent { .. }
        | VectorOp::DirectDelete { .. }
        | VectorOp::DirectUpdate { .. }
        | VectorOp::DirectTruncate { .. } => super::direct::dispatch(engine, permit, op),

        // Every row of the page must land, or none. Lite's direct write
        // applies one row at a time, so a later row's refusal would leave
        // earlier rows written.
        VectorOp::DirectBatchWrite { collection, .. } => Err(LiteError::Unsupported {
            detail: format!(
                "VectorOp::DirectBatchWrite on '{collection}': an all-or-nothing multi-row \
                 vector-primary write page is not supported in Lite"
            ),
        }),

        // Resolve-before-propose splits a governed write into a read-only
        // resolution and a Raft-replicated apply. Lite has no Raft and no
        // write policy; it applies the direct ops above in one step.
        VectorOp::ResolveDirectWrite(_) => Err(LiteError::BadRequest {
            detail: "ResolveDirectWrite: a Raft resolve-before-propose stage; Lite applies \
                     DirectDelete / DirectUpdate / DirectUpsert directly."
                .to_string(),
        }),

        VectorOp::ResolvedDirectWrite { .. } => Err(LiteError::BadRequest {
            detail: "ResolvedDirectWrite: a Raft resolve-before-propose stage; Lite applies \
                     DirectDelete / DirectUpdate / DirectUpsert directly."
                .to_string(),
        }),

        VectorOp::QueryStats {
            collection,
            field_name,
        } => {
            let index_key = VectorIndexKey::new(collection.as_str(), field_name);
            Ok(vector_query_stats(engine, index_key))
        }

        // ── D. Architectural-mismatch BadRequest ──────────────────────────────
        VectorOp::BatchInsert { .. } => Err(LiteError::BadRequest {
            detail: "BatchInsert: Lite has no batched surrogate allocator; \
                     use repeated Insert calls instead."
                .to_string(),
        }),

        VectorOp::MultiSearch { .. } => Err(LiteError::BadRequest {
            detail: "MultiSearch: Lite has no multi-field RRF fusion path; \
                     query each field separately and fuse in the client."
                .to_string(),
        }),

        VectorOp::Seal { .. } => Err(LiteError::BadRequest {
            detail: "Seal: Lite is segmentless; HNSW lives entirely in-memory and is \
                     checkpointed atomically. Seal is a no-op concept on Lite and \
                     indicates targeting the wrong deployment."
                .to_string(),
        }),

        VectorOp::CompactIndex { .. } => Err(LiteError::BadRequest {
            detail: "CompactIndex: Lite is segmentless; there are no sealed segments to \
                     compact. This operation requires Origin's segmented index lifecycle."
                .to_string(),
        }),

        VectorOp::Rebuild { .. } => Err(LiteError::BadRequest {
            detail: "Rebuild: Lite HnswIndex parameters are fixed at index creation; \
                     drop and recreate to change parameters. Rebuild requires Origin's \
                     segmented index lifecycle."
                .to_string(),
        }),

        // ── E. Sparse inverted index ──────────────────────────────────────────
        VectorOp::SparseInsert { .. }
        | VectorOp::SparseSearch { .. }
        | VectorOp::SparseDelete { .. } => super::sparse::dispatch(engine, permit, op),
        VectorOp::MultiVectorInsert { .. } => Err(LiteError::BadRequest {
            detail: "MultiVectorInsert: Lite has no multi-vector (ColBERT-style) HNSW; \
                     these operations are unsupported on Lite."
                .to_string(),
        }),

        VectorOp::MultiVectorDelete { .. } => Err(LiteError::BadRequest {
            detail: "MultiVectorDelete: Lite has no multi-vector (ColBERT-style) HNSW; \
                     these operations are unsupported on Lite."
                .to_string(),
        }),

        VectorOp::MultiVectorScoreSearch { .. } => Err(LiteError::BadRequest {
            detail: "MultiVectorScoreSearch: Lite has no multi-vector (ColBERT-style) HNSW; \
                     these operations are unsupported on Lite."
                .to_string(),
        }),
    }
}

#[cfg(test)]
#[path = "tests.rs"]
pub(super) mod tests;

#[cfg(test)]
#[path = "admission_tests.rs"]
mod admission_tests;
