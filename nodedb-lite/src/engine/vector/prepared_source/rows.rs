// SPDX-License-Identifier: Apache-2.0
//! Read exact raw source images in bounded storage pages.
use super::VectorSourceMutation;
use crate::{
    engine::vector::{VectorIndexKey, durable},
    error::LiteError,
    storage::engine::StorageEngine,
};
use nodedb_types::Namespace;
use std::collections::HashMap;

pub(super) async fn read_sources<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
    mutations: &[VectorSourceMutation],
    dim: usize,
) -> Result<HashMap<String, Option<Vec<f32>>>, LiteError> {
    let mut sources: HashMap<String, Option<Vec<f32>>> = mutations
        .iter()
        .map(|mutation| (mutation.document_id().to_owned(), None))
        .collect();
    if sources.is_empty() {
        return Ok(sources);
    }
    let prefix = durable::layout::index_prefix(key)?;
    let longest = mutations
        .iter()
        .map(|mutation| mutation.document_id().len())
        .max()
        .unwrap_or(0);
    let budget = dim
        .checked_mul(4)
        .and_then(|size| size.checked_add(prefix.len()))
        .and_then(|size| size.checked_add(longest))
        .ok_or_else(|| LiteError::Backpressure {
            detail: format!(
                "vector source {key} exceeds the read budget; reduce vector dimensions"
            ),
        })?
        .max(65536);
    let mut cursor = None;
    loop {
        let scan = storage
            .scan_prefix_from_budgeted(Namespace::Vector, &prefix, cursor.as_deref(), 128, budget)
            .await?;
        if scan.entries.is_empty() {
            if scan.limit.is_some() {
                return Err(LiteError::Backpressure {
                    detail: format!(
                        "vector source page {key} exceeds {budget} bytes; increase the vector budget"
                    ),
                });
            }
            break;
        }
        for (raw, bytes) in &scan.entries {
            let (owner, doc) =
                durable::layout::parse_key(raw).ok_or_else(|| LiteError::Corrupted {
                    detail: format!(
                        "invalid vector source key {raw:02X?}; restore valid source rows"
                    ),
                })?;
            if &owner != key {
                return Err(LiteError::Corrupted {
                    detail: format!(
                        "vector source key {raw:02X?} belongs to another index; restore valid source rows"
                    ),
                });
            }
            if let Some(value) = sources.get_mut(doc) {
                let vector = durable::rows::decode(bytes).ok_or_else(|| LiteError::Corrupted {
                    detail: format!("vector source {key} document {doc:?} contains invalid f32 bytes; restore valid source rows"),
                })?;
                nodedb_vector::error::check_dim(dim, vector.len())?;
                *value = Some(vector);
            }
        }
        cursor = scan.entries.last().map(|(raw, _)| raw.clone());
        if scan.limit.is_none() {
            break;
        }
    }
    Ok(sources)
}
