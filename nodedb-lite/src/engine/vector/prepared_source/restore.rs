// SPDX-License-Identifier: Apache-2.0
//! Reconstruct source-only graphs with bounded storage reads and retained bytes.
use crate::{
    engine::vector::{
        HnswIndex, IndexIdMap, VectorIndexKey,
        durable::{self, StoredVectorConfig},
    },
    error::LiteError,
    storage::engine::StorageEngine,
};
use nodedb_types::Namespace;

pub(in crate::engine::vector) async fn rebuild_budgeted<S: StorageEngine>(
    storage: &S,
    key: &VectorIndexKey,
    config: &StoredVectorConfig,
    budget: usize,
) -> Result<Option<(HnswIndex, IndexIdMap)>, LiteError> {
    let prefix = durable::layout::index_prefix(key)?;
    let mut cursor = None;
    let mut index = HnswIndex::new(config.dim, config.params.clone());
    let mut ids = IndexIdMap::default();
    let mut retained = 0usize;
    loop {
        let remaining = budget
            .checked_sub(retained)
            .ok_or_else(|| exhausted(key, budget))?;
        let scan = storage
            .scan_prefix_from_budgeted(
                Namespace::Vector,
                &prefix,
                cursor.as_deref(),
                128,
                remaining.min(1024 * 1024),
            )
            .await?;
        if scan.entries.is_empty() {
            if scan.limit.is_some() {
                return Err(exhausted(key, budget));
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
            let vector = durable::rows::decode(bytes).ok_or_else(|| LiteError::Corrupted { detail: format!("vector source key {raw:02X?} contains invalid f32 bytes; restore valid source rows") })?;
            nodedb_vector::error::check_dim(config.dim, vector.len())?;
            // Reserve every node's maximum graph and metadata cost before insertion.
            let cost = config
                .params
                .m
                .checked_mul(512)
                .and_then(|cost| cost.checked_add(config.params.m0.checked_mul(8)?))
                .and_then(|cost| cost.checked_add(bytes.len().checked_mul(8)?))
                .and_then(|cost| cost.checked_add(doc.len().checked_mul(16)?))
                .and_then(|cost| cost.checked_add(1024))
                .ok_or_else(|| exhausted(key, budget))?;
            retained = retained
                .checked_add(cost)
                .filter(|value| *value <= budget)
                .ok_or_else(|| exhausted(key, budget))?;
            let node = u32::try_from(index.len()).map_err(|_| exhausted(key, budget))?;
            index.insert(vector)?;
            ids.bind(doc, node);
        }
        cursor = scan.entries.last().map(|(raw, _)| raw.clone());
        if scan.limit.is_none() {
            break;
        }
    }
    Ok((!index.is_empty()).then_some((index, ids)))
}
fn exhausted(key: &VectorIndexKey, budget: usize) -> LiteError {
    LiteError::Backpressure {
        detail: format!(
            "vector reconstruction {key} exceeds its {budget} byte reservation; increase the vector budget or restore a checked checkpoint"
        ),
    }
}
