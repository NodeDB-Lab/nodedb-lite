// SPDX-License-Identifier: Apache-2.0

//! Vector search lowering: resolves the optional `ArrayPrefilter` to a
//! surrogate bitmap, then dispatches to
//! `crate::engine::vector::search::run_vector_search`. The SQL filters and
//! payload atoms judge each hit by its row's fields, and each hit answers
//! its row's public id.

use crate::engine::vector::VectorIndexKey;
use nodedb_array::query::slice::{DimRange, Slice};
use nodedb_array::schema::dim_spec::DimType;
use nodedb_array::types::domain::DomainBound;
use nodedb_sql::VectorSearchVisitArgs;
use nodedb_sql::types::plan::ArrayPrefilter;
use nodedb_sql::types_array::ArrayCoordLiteral;
use nodedb_types::result::QueryResult;

use std::collections::HashSet;

use nodedb_types::value::Value;

use crate::engine::vector::search::{
    AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search, run_vector_search_at,
};
use crate::error::LiteError;
use crate::nodedb::lock_ext::LockExt;
use crate::query::document_ops::index_reads::index_lookup;
use crate::query::engine::LiteQueryEngine;
use crate::query::filter_convert::{sql_filters_to_metadata, sql_value_to_value};
use crate::query::physical_visitor::execute_surrogate_scan;
use crate::query::search_cut::{search_cut, search_system_time};
use crate::query::txn::block::TxnBlock;
use crate::query::txn::text::staged_fields;
use crate::query::txn::vector::{StagedSearch, merge_hits, search_metric, staged_candidates};
use crate::storage::engine::StorageEngine;

use super::vector_rows::{SearchRows, admits};
use super::visitor::LiteFut;

/// Coerce an `ArrayCoordLiteral` to a `DomainBound` using the declared `DimType`.
fn coerce_literal(lit: &ArrayCoordLiteral, dtype: DimType) -> Result<DomainBound, LiteError> {
    match (lit, dtype) {
        (ArrayCoordLiteral::Int64(v), DimType::Int64 | DimType::TimestampMs) => {
            Ok(DomainBound::Int64(*v))
        }
        (ArrayCoordLiteral::Float64(v), DimType::Float64) => Ok(DomainBound::Float64(*v)),
        (ArrayCoordLiteral::String(v), DimType::String) => Ok(DomainBound::String(v.clone())),
        (ArrayCoordLiteral::Int64(v), DimType::Float64) => Ok(DomainBound::Float64(*v as f64)),
        _ => Err(LiteError::BadRequest {
            detail: format!(
                "array prefilter: literal {:?} incompatible with dim type {:?}",
                lit, dtype
            ),
        }),
    }
}

/// Build a `RoaringBitmap` from an `ArrayPrefilter` by running a surrogate
/// scan against the array engine. Returns `None` when `prefilter` is `None`.
async fn build_prefilter_bitmap<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    prefilter: Option<&ArrayPrefilter>,
) -> Result<Option<roaring::RoaringBitmap>, LiteError> {
    let prefilter = match prefilter {
        Some(p) => p,
        None => return Ok(None),
    };

    // Resolve named dim ranges to positional Vec<Option<DimRange>> using the
    // array schema stored in the engine's array_state catalog.
    let slice_msgpack = {
        let array_state = crate::engine::array::published::array_state_for_read(
            &engine.array_state,
            &prefilter.array_name,
        )
        .await?
        .ok_or_else(|| LiteError::BadRequest {
            detail: format!(
                "array prefilter: array '{}' not found",
                prefilter.array_name
            ),
        })?;
        let schema = array_state.schema.clone();
        let ndims = schema.dims.len();
        let mut dim_ranges: Vec<Option<DimRange>> = vec![None; ndims];
        for named in &prefilter.slice.dim_ranges {
            let idx = schema
                .dims
                .iter()
                .position(|d| d.name == named.dim)
                .ok_or_else(|| LiteError::BadRequest {
                    detail: format!(
                        "array prefilter: array '{}' has no dim '{}'",
                        prefilter.array_name, named.dim
                    ),
                })?;
            let dtype = schema.dims[idx].dtype;
            let lo = coerce_literal(&named.lo, dtype)?;
            let hi = coerce_literal(&named.hi, dtype)?;
            dim_ranges[idx] = Some(DimRange::new(lo, hi));
        }
        let slice = Slice::new(dim_ranges);
        zerompk::to_msgpack_vec(&slice).map_err(|e| LiteError::Serialization {
            detail: format!("encode prefilter slice: {e}"),
        })?
    };

    let bitmap = execute_surrogate_scan(
        &engine.array_state,
        &engine.storage,
        &prefilter.array_name,
        &slice_msgpack,
    )
    .await?;
    Ok(Some(bitmap))
}

/// The nodes of `index_key` whose documents the secondary index on `field`
/// matches to `probe`. The index holds the current state only, and the
/// planner sets no index prefilter on a bitemporal collection.
async fn index_prefilter_nodes<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    index_key: &VectorIndexKey,
    field: &str,
    probe: &nodedb_types::value::Value,
) -> Result<roaring::RoaringBitmap, LiteError> {
    let matched = index_lookup(engine, collection, field, probe).await?;
    let scoped = crate::storage::snapshot_scope::scoped_pin();
    let ids = engine.vector_state.vector_id_map.lock_or_recover();
    let spans = engine.vector_state.node_spans.lock_or_recover();
    let mut nodes = roaring::RoaringBitmap::new();
    match &scoped {
        Some(pin) => {
            pin.check_collection(collection)?;
            let index_spans = spans.index(index_key);
            let sets = index_spans
                .map(|s| s.cut_sets(pin.cut().ordinal))
                .unwrap_or_default();
            let doc_set: HashSet<&str> = matched
                .rows
                .iter()
                .filter_map(|row| match row.first() {
                    Some(nodedb_types::value::Value::String(doc_id)) => Some(doc_id.as_str()),
                    _ => None,
                })
                .collect();
            if let Some(index_ids) = ids.index(index_key) {
                for &doc_id in &doc_set {
                    if let Some(node) = index_ids.node(doc_id)
                        && !sets.hide.contains(node)
                    {
                        nodes.insert(node);
                    }
                }
            }
            if let Some(index_spans) = index_spans {
                for node in sets.revive.iter() {
                    if let Some(doc_id) = index_spans.ended_doc(node)
                        && doc_set.contains(doc_id)
                    {
                        nodes.insert(node);
                    }
                }
            }
        }
        None => {
            if let Some(index_ids) = ids.index(index_key) {
                for row in &matched.rows {
                    if let Some(nodedb_types::value::Value::String(doc_id)) = row.first()
                        && let Some(node) = index_ids.node(doc_id)
                    {
                        nodes.insert(node);
                    }
                }
            }
        }
    }
    Ok(nodes)
}

/// Lower a vector search. Inside a block that wrote the index, the search
/// merges the block's staged vectors over the live graph.
pub(super) fn lower_vector_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    txn: Option<&'a TxnBlock>,
    args: VectorSearchVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    let VectorSearchVisitArgs {
        collection,
        field,
        query_vector,
        top_k,
        ef_search,
        metric,
        filters,
        array_prefilter,
        ann_options,
        skip_payload_fetch,
        payload_filters,
        pk_prefilter,
        index_prefilter,
        temporal,
    } = args;
    let system_time = search_system_time(temporal, collection, "vector search")?;
    if pk_prefilter.is_some() {
        return Err(LiteError::Unsupported {
            detail: format!(
                "vector search on '{collection}' with a primary-key prefilter (pk_prefilter): \
                 Lite ranks every row of the vector index"
            ),
        });
    }
    let prefilter = array_prefilter.cloned();
    let index_probe = index_prefilter
        .map(|p| Ok::<_, LiteError>((p.field.clone(), sql_value_to_value(&p.value)?)))
        .transpose()?;
    // The WHERE clause judges each hit by its row's fields, so every
    // predicate holds, whatever engine stores the row.
    let row_filter = sql_filters_to_metadata(filters, payload_filters)?;
    let collection = collection.to_string();
    let field = field.to_string();
    let query_vector = query_vector.to_vec();
    let ann_options = ann_options.to_runtime();
    Ok(Box::pin(async move {
        let cut = search_cut(engine, "vector search", &collection, system_time).await?;
        let index_key = VectorIndexKey::new(&collection, &field);
        let rows = SearchRows::of(engine, &collection, cut.is_none()).await?;
        let array_bitmap = build_prefilter_bitmap(engine, prefilter.as_ref()).await?;
        let index_bitmap = match &index_probe {
            Some((field, probe)) => {
                Some(index_prefilter_nodes(engine, &collection, &index_key, field, probe).await?)
            }
            None => None,
        };
        let prefilter_bitmap = match (&array_bitmap, index_bitmap) {
            (Some(a), Some(b)) => Some(a.clone() & b),
            (a, b) => a.clone().or(b),
        };
        // A current read inside a block merges every document the block's
        // writes decide. Each one can displace a live hit, so the live
        // search takes that many more.
        let staged = match cut {
            Some(_) => None,
            None => staged_candidates(engine, txn, &index_key, &collection).await?,
        };
        let wanted = top_k.map(|k| {
            staged
                .as_ref()
                .map_or(k, |staged| k.saturating_add(staged.len()))
        });
        // A hit needs its fields when the WHERE judges it or its id is a key.
        let skip_payload = skip_payload_fetch && row_filter.is_empty() && !rows.keyed();
        // The window doubles until enough hits pass the WHERE or the index
        // holds no further candidate.
        let mut k = wanted.unwrap_or(1024);
        let results = loop {
            let request = VectorSearchRequest {
                index_key: &index_key,
                collection: &collection,
                query: &query_vector,
                k,
                filter: SearchFilter {
                    metadata: None,
                    exclude_fields: &[],
                    prefilter_bitmap: prefilter_bitmap.as_ref(),
                    // The statement judges each hit by its rows itself.
                    native_fields: None,
                },
                tuning: AnnTuning {
                    options: Some(&ann_options),
                    metric,
                    ef_search: Some(ef_search),
                },
                skip_payload_fetch: skip_payload,
            };
            let hits = match cut {
                Some(at) => run_vector_search_at(&engine.vector_state, request, at).await?,
                None => run_vector_search(&engine.vector_state, &engine.crdt, request)
                    .await
                    .map_err(|e| LiteError::Query(e.to_string()))?,
            };
            let exhausted = hits.len() < k;
            let mut kept = Vec::with_capacity(hits.len());
            for hit in hits {
                let row = match cut {
                    Some(_) => Some(&hit.metadata),
                    None => rows.live_fields(&hit),
                };
                if admits(engine, &row_filter, row)? {
                    kept.push(hit);
                }
            }
            if (row_filter.is_empty() && wanted.is_some())
                || wanted.is_some_and(|w| kept.len() >= w)
                || exhausted
            {
                if let Some(w) = wanted {
                    kept.truncate(w);
                }
                break kept;
            }
            k = k.saturating_mul(2);
        };
        let fields = match &staged {
            Some(_) => staged_fields(engine, txn, &collection).await?,
            None => Default::default(),
        };
        let results = match &staged {
            Some(staged) => {
                let metric = search_metric(&engine.vector_state, &index_key, metric).await?;
                // Each staged row meets the predicates the live hits meet:
                // - the index probe and the WHERE read its staged fields;
                // - the array prefilter names its document's published node, so a
                //   row the block created never passes it.
                let array_nodes = array_bitmap.as_ref().map(|bitmap| {
                    let ids = engine.vector_state.vector_id_map.lock_or_recover();
                    let index_ids = ids.index(&index_key);
                    staged
                        .keys()
                        .filter(|id| {
                            index_ids
                                .and_then(|index_ids| index_ids.node(id))
                                .is_some_and(|node| bitmap.contains(node))
                        })
                        .cloned()
                        .collect::<HashSet<String>>()
                });
                let mut admitted = HashSet::new();
                for id in staged.keys() {
                    let row = fields.get(id);
                    let probed = index_probe.as_ref().is_none_or(|(field, probe)| {
                        row.and_then(|row| row.get(field)).is_some_and(|value| {
                            crate::query::value_utils::key_equals(value, probe)
                        })
                    });
                    if array_nodes.as_ref().is_none_or(|nodes| nodes.contains(id))
                        && probed
                        && admits(engine, &row_filter, row)?
                    {
                        admitted.insert(id.clone());
                    }
                }
                merge_hits(
                    results,
                    StagedSearch {
                        staged,
                        query: &query_vector,
                        metric,
                        k: top_k.unwrap_or(usize::MAX),
                    },
                    |id| admitted.contains(id),
                )?
            }
            None => results,
        };

        let columns = vec!["id".to_string(), "distance".to_string()];
        let mut out = Vec::with_capacity(results.len());
        for hit in results {
            // A staged row names its own fields. A hit at a cut carries the
            // body it read there.
            let row = match (fields.get(&hit.id), cut) {
                (Some(row), _) => Some(row),
                (None, Some(_)) => Some(&hit.metadata),
                (None, None) => rows.live_fields(&hit),
            };
            let id = rows.public_id(hit.id.clone(), row)?;
            out.push(vec![id, Value::Float(hit.distance as f64)]);
        }
        Ok(QueryResult {
            columns,
            rows: out,
            rows_affected: 0,
            command: None,
        })
    }))
}
