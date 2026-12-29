// SPDX-License-Identifier: Apache-2.0

//! Search family: vector_search/text_search/multi_vector_search/
//! sparse_search/hybrid_search/hybrid_search_triple.

use nodedb_sql::temporal::TemporalScope;
use nodedb_sql::{
    HybridSearchTripleVisitArgs, HybridSearchVisitArgs, TextSearchVisitArgs, VectorSearchVisitArgs,
};

pub(super) use crate::query::visitor::search::SparseSearch;

use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::block::TxnBlock;
use crate::query::visitor::adapter::text_search::lower_text_search;
#[cfg(feature = "vector")]
use crate::query::visitor::adapter::vector_search::lower_vector_search;
use crate::query::visitor::search::{
    lower_hybrid_search, lower_hybrid_search_triple, lower_multi_vector_search, lower_sparse_search,
};
use crate::storage::engine::StorageEngine;

use super::LiteFut;

pub(super) fn vector_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    txn: Option<&'a TxnBlock>,
    args: VectorSearchVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "vector")]
    {
        lower_vector_search(engine, txn, args)
    }
    #[cfg(not(feature = "vector"))]
    {
        let _ = (engine, txn, args);
        Err(LiteError::EngineNotCompiled {
            engine: "vector",
            feature: "vector",
        })
    }
}

pub(super) fn text_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: TextSearchVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    #[cfg(feature = "fts")]
    {
        lower_text_search(engine, args)
    }
    #[cfg(not(feature = "fts"))]
    {
        let _ = (engine, args);
        Err(LiteError::EngineNotCompiled {
            engine: "fts",
            feature: "fts",
        })
    }
}

pub(super) fn multi_vector_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    collection: &str,
    query_vector: &[f32],
    top_k: usize,
    ef_search: usize,
    temporal: &TemporalScope,
) -> Result<LiteFut<'a>, LiteError> {
    lower_multi_vector_search(engine, collection, query_vector, top_k, ef_search, temporal)
}

pub(super) fn sparse_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: SparseSearch<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_sparse_search(engine, args)
}

pub(super) fn hybrid_search<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: HybridSearchVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_hybrid_search(engine, args)
}

pub(super) fn hybrid_search_triple<'a, S: StorageEngine + 'a>(
    engine: &'a LiteQueryEngine<S>,
    args: HybridSearchTripleVisitArgs<'_>,
) -> Result<LiteFut<'a>, LiteError> {
    lower_hybrid_search_triple(engine, args)
}
