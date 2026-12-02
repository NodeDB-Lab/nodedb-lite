// SPDX-License-Identifier: Apache-2.0

//! Turning reranked HNSW nodes into search results: resolve each node's
//! document id, attach its row fields, and apply the metadata post-filter.

use std::collections::HashMap;

use nodedb_types::filter::MetadataFilter;
use nodedb_types::result::SearchResult;
use nodedb_vector::rerank::Ranked;

use crate::engine::crdt::CrdtPublished;
use crate::engine::vector::IndexIdMap;
use crate::engine::vector::spans::IndexSpans;
use crate::error::LiteError;

use super::filter::{NativeFields, RowFields, search_fields};

/// What hydration reads and how it shapes each result.
pub(super) struct Hydration<'a> {
    /// The searched index's node bindings.
    pub ids: Option<&'a IndexIdMap>,
    /// Optional ended-node spans for resolving historical node bindings.
    pub spans: Option<&'a IndexSpans>,
    pub crdt: &'a CrdtPublished,
    /// The stored rows of a strict or columnar collection.
    pub native: Option<&'a NativeFields>,
    pub collection: &'a str,
    pub filter: Option<&'a MetadataFilter>,
    /// Vector-internal fields left out of the metadata.
    pub exclude_fields: &'a [&'a str],
    /// Return no metadata. A post-filter still reads the row.
    pub skip_payload_fetch: bool,
}

impl Hydration<'_> {
    /// The results for `ranked`, in rank order, without rows the filter drops.
    /// A row that does not read as a document fails the search.
    pub(super) fn results(&self, ranked: Vec<Ranked>) -> Result<Vec<SearchResult>, LiteError> {
        let mut results = Vec::with_capacity(ranked.len());
        for r in ranked {
            if let Some(result) = self.result(r)? {
                results.push(result);
            }
        }
        Ok(results)
    }

    fn result(&self, r: Ranked) -> Result<Option<SearchResult>, LiteError> {
        let doc_id = self
            .ids
            .and_then(|ids| ids.doc_id(r.id))
            .or_else(|| self.spans.and_then(|spans| spans.ended_doc(r.id)))
            .map_or_else(|| r.id.to_string(), str::to_owned);

        let needs_payload = !self.skip_payload_fetch || self.filter.is_some();
        // A missing row matches and reports as a row with no field.
        let row = if needs_payload {
            search_fields(
                self.crdt,
                self.native,
                self.collection,
                &doc_id,
                self.exclude_fields,
            )?
            .unwrap_or_default()
        } else {
            RowFields::default()
        };

        if let Some(f) = self.filter
            && !row.matches(f)
        {
            return Ok(None);
        }
        // Honor skip_payload_fetch even when the filter forced a read: the
        // caller asked for no payload in the result.
        let metadata = if self.skip_payload_fetch {
            HashMap::new()
        } else {
            row.into_owned()
        };

        Ok(Some(SearchResult {
            id: doc_id,
            node_id: None,
            distance: r.distance,
            metadata,
        }))
    }
}
