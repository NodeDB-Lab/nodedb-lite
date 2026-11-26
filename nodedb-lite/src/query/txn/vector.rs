// SPDX-License-Identifier: Apache-2.0

//! A block's own vector writes, as its vector searches see them.
//!
//! The live HNSW graph changes only after the block's batch commits. A
//! vector search inside the block over an index the block wrote reads the
//! graph with every vector the block upserted or deleted taken out. Each
//! vector the block upserted then competes with its exact distance to the
//! query, under the metric of the search.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use nodedb_types::collection_config::VectorPrimaryConfig;
use nodedb_types::result::SearchResult;
use nodedb_types::value::Value;
use nodedb_types::vector_distance::DistanceMetric;

use crate::engine::vector::prepared_source::VectorSourceMutation;
use crate::engine::vector::{VectorIndexKey, VectorState};
use crate::error::LiteError;
use crate::nodedb::LockExt;
use crate::query::engine::LiteQueryEngine;
use crate::storage::engine::StorageEngine;

use super::block::TxnBlock;

/// A row's vector per field. None marks a field the row clears.
pub(crate) type FieldVectors = BTreeMap<String, Option<Vec<f32>>>;

/// The staged vector changes of one vector-primary index of a block.
#[derive(Clone)]
pub(crate) struct StagedVectors {
    pub(crate) collection: String,
    pub(crate) field: String,
    /// Every vector change of the block's statements, in order.
    pub(crate) mutations: Vec<VectorSourceMutation>,
    /// The index config the block's writes resolved. `None` keeps the stored one.
    pub(crate) primary: Option<VectorPrimaryConfig>,
    /// Each changed row for the outbound queue: id, vector, public row.
    pub(crate) outbound: Vec<(String, Option<Vec<f32>>, Value)>,
    /// A truncate of the block cleared the index. COMMIT restarts its graph
    /// empty when no vector of the block's later writes stays.
    pub(crate) reset: bool,
    /// The outbound entries of the block's vector API writes, in order.
    #[cfg(not(target_arch = "wasm32"))]
    pub(crate) pending: Vec<crate::sync::outbound::vector::PendingVectorOperation>,
}

impl StagedVectors {
    pub(crate) fn new(collection: &str, field: &str) -> Self {
        Self {
            collection: collection.to_owned(),
            field: field.to_owned(),
            mutations: Vec::new(),
            primary: None,
            outbound: Vec::new(),
            reset: false,
            #[cfg(not(target_arch = "wasm32"))]
            pending: Vec::new(),
        }
    }

    /// Whether COMMIT restarts the index's graph empty: a truncate cleared
    /// it and no later write left a vector in it.
    pub(crate) fn restarts_empty(&self) -> bool {
        self.reset && self.finals().values().all(Option::is_none)
    }

    /// The final staged vector of each document the block wrote. `None`
    /// names a document whose vector the block deleted.
    pub(crate) fn finals(&self) -> FieldVectors {
        let mut finals = BTreeMap::new();
        for mutation in &self.mutations {
            match mutation {
                VectorSourceMutation::Upsert {
                    document_id,
                    vector,
                    ..
                } => {
                    finals.insert(document_id.clone(), Some(vector.clone()));
                }
                VectorSourceMutation::Delete { document_id, .. } => {
                    finals.insert(document_id.clone(), None);
                }
            }
        }
        finals
    }
}

/// The final vector of each document of index `key` that the block wrote.
/// `None` outside a block, and for an index the block never wrote.
///
/// A vector-primary index reads the block's staged mutations. A strict
/// collection's VECTOR column reads the rows of the block's candidate.
pub(crate) fn staged_vectors<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    txn: Option<&TxnBlock>,
    key: &VectorIndexKey,
) -> Result<Option<FieldVectors>, LiteError> {
    let Some(block) = txn else {
        return Ok(None);
    };
    let state = block.state()?;
    if let Some(staged) = state.vectors.get(key) {
        return Ok(Some(staged.finals()));
    }
    let Some(candidate) = state.strict.get(key.collection()) else {
        return Ok(None);
    };
    crate::query::document_ops::unit::staged_row_vectors(
        engine,
        key.collection(),
        candidate,
        key.field(),
    )
}

/// Every document of index `key` whose search hit the block's writes
/// decide, with the vector it competes with. `None` outside a block, and
/// when the block wrote neither the index nor a row of `collection`.
///
/// - a document whose vector the block wrote takes its staged vector;
/// - a row the block deleted takes no vector, so its live hit drops;
/// - a row the block changed takes its published vector, so its staged
///   fields judge it in place of its published ones.
pub(crate) async fn staged_candidates<S: StorageEngine>(
    engine: &LiteQueryEngine<S>,
    txn: Option<&TxnBlock>,
    key: &VectorIndexKey,
    collection: &str,
) -> Result<Option<FieldVectors>, LiteError> {
    let Some(block) = txn else {
        return Ok(None);
    };
    let finals = staged_vectors(engine, Some(block), key)?;
    let documents = super::text::staged_documents(engine, Some(block), collection).await?;
    let Some(documents) = documents else {
        return Ok(finals);
    };
    let mut candidates = finals.unwrap_or_default();
    let published: BTreeMap<String, Vec<f32>> =
        crate::engine::vector::durable::load_collection(&*engine.storage, key)
            .await?
            .into_iter()
            .collect();
    for (id, fields) in documents {
        if candidates.contains_key(&id) {
            continue;
        }
        match fields {
            None => {
                candidates.insert(id, None);
            }
            Some(_) => {
                if let Some(vector) = published.get(&id) {
                    candidates.insert(id, Some(vector.clone()));
                }
            }
        }
    }
    Ok(Some(candidates))
}

/// The metric a search of `key` ranks by: `requested`, else the index's own.
pub(crate) async fn search_metric<S: StorageEngine>(
    state: &Arc<VectorState<S>>,
    key: &VectorIndexKey,
    requested: Option<DistanceMetric>,
) -> Result<DistanceMetric, LiteError> {
    if let Some(metric) = requested {
        return Ok(metric);
    }
    if let Some(metric) = crate::engine::vector::resident::lock_resident(state, key)
        .await?
        .get(key)
        .map(|index| index.metric())
    {
        return Ok(metric);
    }
    Ok(state
        .per_index_config
        .lock_or_recover()
        .get(key)
        .map_or(DistanceMetric::Cosine, |config| config.metric))
}

/// The hits a search inside a block returns.
pub(crate) struct StagedSearch<'a> {
    /// The final vector of each document the block wrote.
    pub(crate) staged: &'a BTreeMap<String, Option<Vec<f32>>>,
    pub(crate) query: &'a [f32],
    pub(crate) metric: DistanceMetric,
    pub(crate) k: usize,
}

/// `live` hits merged with the block's staged vectors, nearest first.
///
/// A live hit of a document the block wrote drops. Each staged vector that
/// `admits` keeps joins with its exact distance to the query. The result
/// keeps the `k` nearest, ties broken by id.
pub(crate) fn merge_hits(
    live: Vec<SearchResult>,
    search: StagedSearch<'_>,
    admits: impl Fn(&str) -> bool,
) -> Result<Vec<SearchResult>, LiteError> {
    let StagedSearch {
        staged,
        query,
        metric,
        k,
    } = search;
    let mut hits: Vec<SearchResult> = live
        .into_iter()
        .filter(|hit| !staged.contains_key(&hit.id))
        .collect();
    for (id, vector) in staged {
        let Some(vector) = vector else {
            continue;
        };
        if !admits(id) {
            continue;
        }
        nodedb_vector::error::check_dim(vector.len(), query.len())?;
        hits.push(SearchResult {
            id: id.clone(),
            node_id: None,
            distance: nodedb_vector::distance::distance(query, vector, metric),
            metadata: HashMap::new(),
        });
    }
    hits.sort_by(|a, b| {
        a.distance
            .partial_cmp(&b.distance)
            .unwrap_or(Ordering::Equal)
            .then_with(|| a.id.cmp(&b.id))
    });
    hits.truncate(k);
    Ok(hits)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hit(id: &str, distance: f32) -> SearchResult {
        SearchResult {
            id: id.into(),
            node_id: None,
            distance,
            metadata: HashMap::new(),
        }
    }

    #[test]
    fn own_vectors_rank_by_exact_distance_and_own_deletes_drop() {
        let staged = BTreeMap::from([
            ("own".to_owned(), Some(vec![1.0, 0.0])),
            ("gone".to_owned(), None),
        ]);
        let live = vec![hit("gone", 0.0), hit("far", 0.5)];
        let merged = merge_hits(
            live,
            StagedSearch {
                staged: &staged,
                query: &[1.0, 0.0],
                metric: DistanceMetric::L2,
                k: 5,
            },
            |_| true,
        )
        .expect("merge");
        let ids: Vec<&str> = merged.iter().map(|hit| hit.id.as_str()).collect();
        assert_eq!(ids, ["own", "far"]);
        assert_eq!(merged[0].distance, 0.0);
    }

    #[test]
    fn a_staged_vector_of_another_width_fails() {
        let staged = BTreeMap::from([("own".to_owned(), Some(vec![1.0]))]);
        let result = merge_hits(
            Vec::new(),
            StagedSearch {
                staged: &staged,
                query: &[1.0, 0.0],
                metric: DistanceMetric::L2,
                k: 5,
            },
            |_| true,
        );
        assert!(result.is_err());
    }

    #[test]
    fn finals_keep_the_last_change_of_each_document() {
        let mut staged = StagedVectors::new("c", "v");
        staged.mutations = vec![
            VectorSourceMutation::Upsert {
                document_id: "a".into(),
                vector: vec![1.0],
                ordinal: 0,
            },
            VectorSourceMutation::Delete {
                document_id: "a".into(),
                ordinal: 0,
            },
            VectorSourceMutation::Upsert {
                document_id: "b".into(),
                vector: vec![2.0],
                ordinal: 0,
            },
        ];
        let finals = staged.finals();
        assert_eq!(finals.get("a"), Some(&None));
        assert_eq!(finals.get("b"), Some(&Some(vec![2.0])));
    }
}
