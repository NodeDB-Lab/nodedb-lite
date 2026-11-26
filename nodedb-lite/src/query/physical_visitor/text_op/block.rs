// SPDX-License-Identifier: Apache-2.0

//! Text and hybrid reads inside a transaction block.
//!
//! A statement of a block runs with the block in task-local scope. A text
//! read of a collection the block wrote reads the index through the block's
//! staged rows. A hybrid read merges both legs: the text leg reads the
//! staged rows, and the vector leg the staged vectors.

use std::collections::{BTreeMap, HashSet};

use nodedb_crs::CrsContext;
use nodedb_types::result::SearchResult;
use nodedb_types::value::Value;

use crate::engine::fts::manager::BlockDocuments;
use crate::engine::vector::VectorIndexKey;
use crate::error::LiteError;
use crate::query::engine::LiteQueryEngine;
use crate::query::txn::scope::scoped_block;
use crate::query::txn::text::staged_documents;
use crate::query::txn::vector::{
    FieldVectors, StagedSearch, merge_hits, search_metric, staged_vectors,
};
use crate::storage::engine::StorageEngine;

use super::rows::TextRowGate;

/// The rows the block in scope wrote to `collection`. `None` outside a
/// block, and for a collection the block never wrote.
pub(super) async fn scoped_documents<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    collection: &str,
) -> Result<Option<BlockDocuments>, LiteError> {
    match scoped_block() {
        Some(block) => staged_documents(engine, Some(&block), collection).await,
        None => Ok(None),
    }
}

/// The current ids of `collection` a block read lists: `published` with
/// each row the block deleted taken out and each row it kept added.
pub(super) fn overlay_ids(
    published: Vec<String>,
    staged: Option<&BlockDocuments>,
) -> std::collections::BTreeSet<String> {
    let mut ids: std::collections::BTreeSet<String> = published.into_iter().collect();
    for (id, fields) in staged.into_iter().flatten() {
        match fields {
            Some(_) => ids.insert(id.clone()),
            None => ids.remove(id),
        };
    }
    ids
}

/// The final vector of each document of `key` the block in scope wrote.
/// `None` outside a block, and for an index the block never wrote.
pub(super) fn scoped_vectors<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    key: &VectorIndexKey,
) -> Result<Option<FieldVectors>, LiteError> {
    match scoped_block() {
        Some(block) => staged_vectors(engine, Some(&block), key),
        None => Ok(None),
    }
}

/// `admitted` with the block's staged rows: each staged row leaves, and each
/// staged row the block kept joins when the gate admits it. `None` stays
/// `None`, since every row is then eligible.
pub(super) fn admitted_staged(
    admitted: Option<HashSet<String>>,
    staged: &BlockDocuments,
    gate: &TextRowGate,
    crs: &CrsContext<'_>,
) -> Result<Option<HashSet<String>>, LiteError> {
    let Some(mut admitted) = admitted else {
        return Ok(None);
    };
    for (id, fields) in staged {
        admitted.remove(id);
        if let Some(fields) = fields
            && gate.admits(&Value::Object(fields.clone()), crs)?
        {
            admitted.insert(id.clone());
        }
    }
    Ok(Some(admitted))
}

/// The staged state of one hybrid read inside a block.
pub(super) struct BlockLegs {
    /// The rows the block wrote to the collection.
    pub(super) documents: Option<BlockDocuments>,
    /// The final vector of each document of the vector index the block wrote.
    pub(super) vectors: Option<FieldVectors>,
}

impl BlockLegs {
    /// The staged state the block in scope holds for a hybrid read of
    /// `collection` and its `key` vector index. `None` when it holds none.
    pub(super) async fn of<S: StorageEngine>(
        engine: &LiteQueryEngine<S>,
        collection: &str,
        key: &VectorIndexKey,
    ) -> Result<Option<Self>, LiteError> {
        let documents = scoped_documents(engine, collection).await?;
        let vectors = scoped_vectors(engine, key)?;
        if documents.is_none() && vectors.is_none() {
            return Ok(None);
        }
        Ok(Some(Self { documents, vectors }))
    }

    /// The number of extra live hits the vector leg takes, so the staged
    /// vectors cannot shrink it below its limit.
    pub(super) fn vector_margin(&self) -> usize {
        self.vectors.as_ref().map_or(0, BTreeMap::len)
    }

    /// The vector leg's `live` hits merged with the staged vectors, under
    /// the index's own metric. The leg keeps `k` hits.
    pub(super) async fn merge_vectors<S: StorageEngine>(
        &self,
        engine: &LiteQueryEngine<S>,
        key: &VectorIndexKey,
        query: &[f32],
        k: usize,
        live: Vec<SearchResult>,
    ) -> Result<Vec<SearchResult>, LiteError> {
        let Some(staged) = &self.vectors else {
            return Ok(live);
        };
        let metric = search_metric(&engine.vector_state, key, None).await?;
        merge_hits(
            live,
            StagedSearch {
                staged,
                query,
                metric,
                k,
            },
            |_| true,
        )
    }
}
