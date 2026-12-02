// SPDX-License-Identifier: Apache-2.0

//! Hybrid reads: vector + BM25 text fused via RRF, with an optional graph
//! BFS leg. One system-time scope reads every leg. At a cut, each leg reads
//! its index at the cut and admits the document bodies visible there.

use crate::engine::vector::VectorIndexKey;
use std::collections::HashSet;
use std::sync::Arc;

use nodedb_graph::Direction;
use nodedb_graph::traversal::DEFAULT_MAX_VISITED;
use nodedb_query::fusion::{FusedResult, RankedResult, reciprocal_rank_fusion_weighted};
use nodedb_types::result::{QueryResult, SearchResult};
use nodedb_types::text_search::{QueryMode, TextSearchParams};
use nodedb_types::value::Value;

use nodedb_mem::{EngineId, ScopedMemory};
use nodedb_types::{DatabaseId, SystemTimeScope, TenantId};

use crate::engine::fts::manager::CutScope;
use crate::engine::fts::{
    TextSearchRequest, run_text_search, run_text_search_at, run_text_search_staged,
};
use crate::engine::graph::index::CsrIndex;
use crate::engine::graph::published::csr_view_for_collection;
use crate::engine::vector::search::{
    AnnTuning, SearchFilter, VectorSearchRequest, run_vector_search, run_vector_search_at,
};
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::graph_ops::temporal::{HistoricalCut, historical_view};
use crate::query::search_cut::search_cut;
use crate::storage::engine::StorageEngine;

use super::super::adapter::LitePhysicalFut;
use super::block::{BlockLegs, admitted_staged};
use super::public_ids::PublicIds;
use super::rows::{TextRowGate, admitted_at, admitted_current, is_eligible};

/// `TextOp::HybridSearch` inputs.
pub(super) struct HybridArgs<'o> {
    pub collection: &'o str,
    /// Vector column the vector leg searches. Empty searches the
    /// collection's default vector index.
    pub vector_field: &'o str,
    /// Field index the text leg reads. Empty reads the whole-document index.
    pub text_field: &'o str,
    pub query_vector: &'o [f32],
    pub query_text: &'o str,
    pub filters: &'o [u8],
    pub top_k: usize,
    pub mode: QueryMode,
    pub fuzzy: bool,
    pub vector_weight: f32,
    pub rls_filters: &'o [u8],
    pub score_alias: Option<&'o str>,
    /// The system time every leg reads at.
    pub system_time: SystemTimeScope,
}

/// `TextOp::HybridSearchTriple` inputs.
pub(super) struct HybridTripleArgs<'o> {
    pub collection: &'o str,
    /// Vector column the vector leg searches. Empty searches the
    /// collection's default vector index.
    pub vector_field: &'o str,
    /// Field index the text leg reads. Empty reads the whole-document index.
    pub text_field: &'o str,
    pub query_vector: &'o [f32],
    pub query_text: &'o str,
    pub filters: &'o [u8],
    pub graph_seed_id: &'o str,
    pub graph_depth: usize,
    pub graph_edge_label: Option<&'o str>,
    pub top_k: usize,
    pub mode: QueryMode,
    pub fuzzy: bool,
    pub rrf_k: (f64, f64, f64),
    pub rls_filters: &'o [u8],
    pub score_alias: Option<&'o str>,
    /// The system time every leg reads at.
    pub system_time: SystemTimeScope,
}

/// The rows the legs of one hybrid read admit, and the cut they read at.
enum Admission {
    /// A current read. `None` admits every row. Inside a block, `staged`
    /// holds what the block wrote to the collection and its vector index.
    Current {
        ids: Option<HashSet<String>>,
        staged: Option<BlockLegs>,
    },
    /// A read at ordinal `at`: the admitted documents visible there.
    At { ids: HashSet<String>, at: i64 },
}

impl Admission {
    /// The admission of a hybrid read of `collection` and its `key` vector
    /// index at `system_time`.
    async fn of<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        key: &VectorIndexKey,
        gate: &TextRowGate,
        system_time: SystemTimeScope,
    ) -> Result<Self, LiteError> {
        match search_cut(engine, HYBRID_SEARCH, collection, system_time).await? {
            None => {
                let mut ids = admitted_current(engine, collection, gate).await?;
                let staged = BlockLegs::of(engine, collection, key).await?;
                if let Some(documents) = staged.as_ref().and_then(|legs| legs.documents.as_ref()) {
                    ids = admitted_staged(ids, documents, gate, &engine.crs_context())?;
                }
                Ok(Self::Current { ids, staged })
            }
            Some(at) => Ok(Self::At {
                ids: admitted_at(engine, collection, gate, at).await?,
                at,
            }),
        }
    }

    /// The admitted ids. `None` admits every row.
    fn ids(&self) -> Option<&HashSet<String>> {
        match self {
            Self::Current { ids, .. } => ids.as_ref(),
            Self::At { ids, .. } => Some(ids),
        }
    }

    /// The ordinal of the cut. `None` reads the current state.
    fn at(&self) -> Option<i64> {
        match self {
            Self::Current { .. } => None,
            Self::At { at, .. } => Some(*at),
        }
    }
}

/// The name of a hybrid search in error text.
const HYBRID_SEARCH: &str = "hybrid search";

/// The text and vector legs shared by both hybrid reads.
struct Legs {
    collection: String,
    vector_field: String,
    text_field: String,
    query_vector: Vec<f32>,
    query_text: String,
    /// Hits each leg fetches before fusion.
    leg_k: usize,
    params: TextSearchParams,
}

/// The vector index key of `field` in `collection`: the bare collection for
/// the default index, else `"{collection}:{field}"`.
fn vector_index_key(collection: &str, field: &str) -> VectorIndexKey {
    VectorIndexKey::new(collection, field)
}

impl Legs {
    /// The vector index the vector leg reads.
    fn index_key(&self) -> VectorIndexKey {
        vector_index_key(&self.collection, &self.vector_field)
    }

    /// Run the text leg and the vector leg at the cut of `admission`. Each
    /// leg keeps only the rows it admits. Inside a block, each leg merges
    /// what the block staged.
    async fn run<S: StorageEngine>(
        &self,
        engine: &LiteQueryEngine<S>,
        admission: &Admission,
    ) -> Result<(Vec<SearchResult>, Vec<SearchResult>), LiteError> {
        let fts_state = &engine.fts_state;
        let vector_state = &engine.vector_state;
        let crdt = &engine.crdt;
        let index_key = self.index_key();
        let staged = match admission {
            Admission::Current { staged, .. } => staged.as_ref(),
            Admission::At { .. } => None,
        };
        let request = VectorSearchRequest {
            index_key: &index_key,
            collection: &self.collection,
            query: &self.query_vector,
            k: self
                .leg_k
                .saturating_add(staged.map_or(0, BlockLegs::vector_margin)),
            filter: SearchFilter::default(),
            tuning: AnnTuning::default(),
            skip_payload_fetch: false,
        };
        let (text_results, mut vector_results) = match admission {
            Admission::Current { ids, .. } => {
                let text_request = TextSearchRequest {
                    collection: &self.collection,
                    field: &self.text_field,
                    query: &self.query_text,
                    top_k: self.leg_k,
                    params: &self.params,
                    allowed_ids: ids.as_ref(),
                };
                let text = match staged.and_then(|legs| legs.documents.as_ref()) {
                    Some(documents) => {
                        run_text_search_staged(fts_state, crdt, text_request, documents)?
                    }
                    None => run_text_search(fts_state, crdt, text_request)?,
                };
                let vector = run_vector_search(vector_state, crdt, request)
                    .await
                    .map_err(|e| LiteError::Query(e.to_string()))?;
                let vector = match staged {
                    Some(legs) => {
                        legs.merge_vectors(
                            engine,
                            &index_key,
                            &self.query_vector,
                            self.leg_k,
                            vector,
                        )
                        .await?
                    }
                    None => vector,
                };
                (text, vector)
            }
            Admission::At { ids, at } => {
                let cut = CutScope {
                    params: &self.params,
                    allowed: Some(ids),
                    at: *at,
                };
                let text = run_text_search_at(
                    fts_state,
                    &self.collection,
                    &self.text_field,
                    &self.query_text,
                    self.leg_k,
                    cut,
                )?;
                let vector = run_vector_search_at(vector_state, request, *at).await?;
                (text, vector)
            }
        };
        vector_results.retain(|r| is_eligible(admission.ids(), &r.id));
        Ok((text_results, vector_results))
    }
}

/// Resolve the `Arc<CsrIndex>` the graph leg walks: live/pinned CSR, or
/// built from edge history at `admission.at()`.
async fn graph_csr<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
    admission: &Admission,
) -> Result<Option<Arc<CsrIndex>>, LiteError> {
    let Some(at) = admission.at() else {
        return csr_view_for_collection(&engine.csr, collection);
    };
    let memory = ScopedMemory::new(
        Arc::clone(&engine.governor),
        DatabaseId::DEFAULT,
        TenantId::new(0),
        EngineId::Graph,
    );
    let cut = HistoricalCut {
        system_as_of: Some(at),
        valid_at_ms: None,
    };
    let (view, key) =
        historical_view(&engine.storage, &engine.csr, &memory, Some(collection), cut).await?;
    let guard = view.lock().map_err(|_| LiteError::LockPoisoned)?;
    Ok(guard.get(&key).cloned())
}

/// Rank search results in their returned order under `source`.
fn ranked(results: &[SearchResult], source: &'static str) -> Vec<RankedResult> {
    results
        .iter()
        .enumerate()
        .map(|(rank, r)| RankedResult {
            document_id: r.id.clone(),
            rank,
            score: 1.0 - r.distance,
            source,
        })
        .collect()
}

/// `id` + fused-score rows.
fn fused_result(score_alias: Option<String>, fused: Vec<FusedResult>) -> QueryResult {
    QueryResult {
        columns: vec![
            "id".to_string(),
            score_alias.unwrap_or_else(|| "rrf_score".to_string()),
        ],
        rows: fused
            .into_iter()
            .map(|f| vec![Value::String(f.document_id), Value::Float(f.rrf_score)])
            .collect(),
        rows_affected: 0,
        command: None,
    }
}

/// `TextOp::HybridSearch`: vector and text legs fused with weighted RRF.
/// The filters restrict both legs before fusion.
pub(super) fn hybrid_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: HybridArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let gate = TextRowGate::new(args.filters, args.rls_filters)?;
    let legs = Legs {
        collection: args.collection.to_owned(),
        vector_field: args.vector_field.to_owned(),
        text_field: args.text_field.to_owned(),
        query_vector: args.query_vector.to_vec(),
        query_text: args.query_text.to_owned(),
        leg_k: args.top_k.saturating_mul(3),
        params: TextSearchParams {
            mode: args.mode,
            fuzzy: args.fuzzy,
        },
    };
    let top_k = args.top_k;
    let vector_weight = args.vector_weight;
    let score_alias = args.score_alias.map(str::to_owned);
    let system_time = args.system_time;
    Ok(Box::pin(async move {
        let admission = Admission::of(
            engine,
            &legs.collection,
            &legs.index_key(),
            &gate,
            system_time,
        )
        .await?;
        let (text_results, vector_results) = legs.run(engine, &admission).await?;

        let text_k = 60.0 * (1.0 - vector_weight as f64);
        let vector_k = 60.0 * vector_weight as f64;
        let fused = reciprocal_rank_fusion_weighted(
            &[
                ranked(&vector_results, "vector"),
                ranked(&text_results, "text"),
            ],
            &[vector_k, text_k],
            top_k,
        );
        PublicIds::of(engine, &legs.collection, admission.at())
            .await?
            .publish(fused_result(score_alias, fused))
    }))
}

/// `TextOp::HybridSearchTriple`: vector, text, and graph BFS legs fused with
/// per-source RRF constants. The filters restrict every leg before fusion:
/// the graph walk reaches rows regardless of them, and only admitted rows
/// enter its ranked list.
pub(super) fn hybrid_search_triple<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: HybridTripleArgs<'_>,
) -> Result<LitePhysicalFut<'a>, LiteError> {
    let gate = TextRowGate::new(args.filters, args.rls_filters)?;
    let legs = Legs {
        collection: args.collection.to_owned(),
        vector_field: args.vector_field.to_owned(),
        text_field: args.text_field.to_owned(),
        query_vector: args.query_vector.to_vec(),
        query_text: args.query_text.to_owned(),
        leg_k: args.top_k.saturating_mul(3),
        params: TextSearchParams {
            mode: args.mode,
            fuzzy: args.fuzzy,
        },
    };
    let graph_seed_id = args.graph_seed_id.to_owned();
    let graph_depth = args.graph_depth;
    let graph_edge_label = args.graph_edge_label.map(str::to_owned);
    let top_k = args.top_k;
    let (kv, kt, kg) = args.rrf_k;
    let score_alias = args.score_alias.map(str::to_owned);
    let system_time = args.system_time;
    Ok(Box::pin(async move {
        let admission = Admission::of(
            engine,
            &legs.collection,
            &legs.index_key(),
            &gate,
            system_time,
        )
        .await?;
        let admitted = admission.ids();
        // Legs 1 and 2: text search and vector search.
        let (text_results, vector_results) = legs.run(engine, &admission).await?;

        // Leg 3: graph BFS from seed node, over the graph at the read's cut.
        let graph_ranked: Vec<RankedResult> = if graph_depth > 0 {
            match graph_csr(engine, &legs.collection, &admission).await? {
                Some(csr_idx) => {
                    let max_vis = graph_depth
                        .saturating_mul(legs.leg_k)
                        .max(DEFAULT_MAX_VISITED);
                    let label = graph_edge_label.as_deref();
                    csr_idx
                        .traverse_bfs(
                            nodedb_graph::BfsParams {
                                start_nodes: &[graph_seed_id.as_str()],
                                label_filter: label.as_slice(),
                                direction: Direction::Out,
                                max_depth: graph_depth,
                                max_visited: max_vis,
                                frontier_bitmap: None,
                            },
                            None,
                        )
                        .into_iter()
                        .filter(|id| is_eligible(admitted, id))
                        .enumerate()
                        .map(|(rank, id)| RankedResult {
                            document_id: id,
                            rank,
                            score: 0.0,
                            source: "graph",
                        })
                        .collect()
                }
                None => Vec::new(),
            }
        } else {
            Vec::new()
        };

        let fused = reciprocal_rank_fusion_weighted(
            &[
                ranked(&vector_results, "vector"),
                ranked(&text_results, "text"),
                graph_ranked,
            ],
            &[kv, kt, kg],
            top_k,
        );
        PublicIds::of(engine, &legs.collection, admission.at())
            .await?
            .publish(fused_result(score_alias, fused))
    }))
}
