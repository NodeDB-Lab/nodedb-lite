// SPDX-License-Identifier: Apache-2.0
//! Read the exact raw source image of each mutated document by point lookup.
use super::VectorSourceMutation;
use crate::{
    engine::vector::{VectorIndexKey, durable},
    error::LiteError,
    storage::engine::StorageEngine,
};
use nodedb_types::Namespace;
use std::collections::HashMap;

/// The stored vector of every document `mutations` names, `None` when it has none.
///
/// Each read is one key, so the cost follows the mutations and never the index size.
pub(super) async fn read_sources<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
    mutations: &[VectorSourceMutation],
    dim: usize,
) -> Result<HashMap<String, Option<Vec<f32>>>, LiteError> {
    let mut sources: HashMap<String, Option<Vec<f32>>> = HashMap::new();
    for mutation in mutations {
        let doc = mutation.document_id();
        if sources.contains_key(doc) {
            continue;
        }
        let raw = durable::layout::key(key, doc)?;
        let image = match storage.get(Namespace::Vector, &raw).await? {
            Some(bytes) => {
                let vector = durable::rows::decode(&bytes).ok_or_else(|| LiteError::Corrupted {
                    detail: format!("vector source {key} document {doc:?} contains invalid f32 bytes; restore valid source rows"),
                })?;
                nodedb_vector::error::check_dim(dim, vector.len())?;
                Some(vector)
            }
            None => None,
        };
        sources.insert(doc.to_owned(), image);
    }
    Ok(sources)
}
