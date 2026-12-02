// SPDX-License-Identifier: Apache-2.0

//! Vector and text searches inside a transaction block.
//!
//! A search reads the live indexes, then merges every document the block's
//! writes decide. Each such document competes from its staged vector or
//! text, and its staged fields judge the search's filter.

use std::collections::{HashMap, HashSet};

use nodedb_types::error::NodeDbResult;
use nodedb_types::result::SearchResult;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

use crate::engine::fts::{TextSearchRequest, run_text_search_staged};
use crate::engine::vector::search::fields_match;
use crate::nodedb::NodeDbLite;
use crate::query::txn::block::TxnBlock;
use crate::query::txn::text::{staged_documents, staged_fields};
use crate::query::txn::vector::{StagedSearch, merge_hits, search_metric, staged_candidates};
use crate::storage::engine::StorageEngine;

use super::super::vector::TraitVectorSearch;

/// One text search of a block.
pub(super) struct BlockTextSearch<'a> {
    pub(super) collection: &'a str,
    pub(super) field: &'a str,
    pub(super) query: &'a str,
    pub(super) top_k: usize,
    pub(super) params: TextSearchParams,
    pub(super) allowed_ids: Option<&'a HashSet<String>>,
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// A trait vector search inside `block`.
    pub(super) async fn staged_vector_search(
        &self,
        block: &TxnBlock,
        search: TraitVectorSearch<'_>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        let engine = &self.query_engine;
        let Some(staged) =
            staged_candidates(engine, Some(block), search.index_key, search.collection).await?
        else {
            return self.vector_search_internal(search).await;
        };
        let fields = staged_fields(engine, Some(block), search.collection).await?;
        let live = self
            .vector_search_internal(TraitVectorSearch {
                k: search.k.saturating_add(staged.len()),
                ..search
            })
            .await?;
        let metric = search_metric(&self.vector_state, search.index_key, None).await?;
        let mut hits = merge_hits(
            live,
            StagedSearch {
                staged: &staged,
                query: search.query,
                metric,
                k: search.k,
            },
            |id| {
                search.allowed_ids.is_none_or(|ids| ids.contains(id))
                    && search.filter.is_none_or(|filter| {
                        fields
                            .get(id)
                            .is_some_and(|fields| fields_match(fields, filter))
                    })
            },
        )?;
        // A row the block wrote reports its staged fields.
        for hit in &mut hits {
            if let Some(row) = fields.get(&hit.id) {
                hit.metadata = row
                    .iter()
                    .filter(|(name, _)| !search.exclude_fields.contains(&name.as_str()))
                    .map(|(name, value)| (name.clone(), value.clone()))
                    .collect::<HashMap<String, Value>>();
            }
        }
        Ok(hits)
    }

    /// A trait text search inside `block`: a row the block wrote competes
    /// from its staged text.
    pub(super) async fn staged_text_search(
        &self,
        block: &TxnBlock,
        search: BlockTextSearch<'_>,
    ) -> NodeDbResult<Vec<SearchResult>> {
        let BlockTextSearch {
            collection,
            field,
            query,
            top_k,
            params,
            allowed_ids,
        } = search;
        let engine = &self.query_engine;
        let Some(staged) = staged_documents(engine, Some(block), collection).await? else {
            return self
                .text_search_impl(collection, field, query, top_k, params, allowed_ids)
                .await;
        };
        let witness = self.fts_state.commits.scoped_read_witness()?;
        let native_allowed =
            crate::query::text_index::native_text_allowed_ids(engine, collection, allowed_ids)
                .await?;
        let request = TextSearchRequest {
            collection,
            field,
            query,
            top_k,
            params: &params,
            allowed_ids: native_allowed.as_ref().or(allowed_ids),
        };
        let mut result = run_text_search_staged(&self.fts_state, &self.crdt, request, &staged)?;
        crate::query::text_index::hydrate_native_text_hits(engine, collection, &mut result).await?;
        self.fts_state.commits.check_scoped_witness(witness)?;
        Ok(result)
    }
}
