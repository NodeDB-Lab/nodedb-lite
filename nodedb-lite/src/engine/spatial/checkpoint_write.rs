// SPDX-License-Identifier: Apache-2.0

//! Publish exact tree reachability with its catalog and document maps.

#[cfg(test)]
use std::collections::{HashMap, HashSet};

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::spatial::dirty::SpatialFlushCapture;
use crate::engine::spatial::identity::{self, CATALOG_KEY, NEXT_ID_KEY};
#[cfg(test)]
use crate::engine::spatial::index::DocKey;
use crate::storage::engine::{StorageEngine, WriteOp};

/// Selectively write only dirty spatial trees, delete removed trees, and update
/// catalog/next_id only when changed. Never sweeps unrelated clean trees.
pub(crate) async fn flush_spatial_selective<S: StorageEngine>(
    storage: &S,
    capture: &SpatialFlushCapture,
) -> NodeDbResult<()> {
    if capture.dirty_checkpoints.is_empty()
        && capture.removed_trees.is_empty()
        && capture.catalog.is_none()
        && capture.next_id.is_none()
    {
        return Ok(());
    }
    #[cfg(not(target_arch = "wasm32"))]
    let segments = storage.as_spatial_segment_ext();
    #[cfg(not(target_arch = "wasm32"))]
    let native = segments.is_some();
    #[cfg(target_arch = "wasm32")]
    let native = false;

    let mut ops = Vec::new();
    ops.push(crate::engine::spatial::trust::incomplete_op().map_err(NodeDbError::from)?);
    if let Some(keys) = &capture.catalog {
        let refs: Vec<(&str, &str)> = keys.iter().map(|(c, f)| (c.as_str(), f.as_str())).collect();
        ops.push(put(CATALOG_KEY.to_vec(), encode(&refs)?));
    }
    if let Some(next_id) = capture.next_id {
        ops.push(put(NEXT_ID_KEY.to_vec(), encode(&next_id)?));
    }
    for (collection, field) in &capture.removed_trees {
        ops.push(WriteOp::Delete {
            ns: Namespace::Spatial,
            key: identity::docmap_key(collection, field)?,
        });
        ops.push(WriteOp::Delete {
            ns: Namespace::Spatial,
            key: identity::tree_key(collection, field)?,
        });
    }
    let envelopes: Vec<_> = capture
        .dirty_checkpoints
        .iter()
        .map(|(_, _, tree)| crate::storage::checksum::wrap(tree))
        .collect();
    for ((collection, field, _), envelope) in capture.dirty_checkpoints.iter().zip(&envelopes) {
        let pairs = capture
            .docmaps
            .get(&(collection.clone(), field.clone()))
            .map(Vec::as_slice)
            .unwrap_or(&[]);
        ops.push(put(
            identity::docmap_key(collection, field)?,
            encode(&pairs)?,
        ));
        let pointer = if native {
            encode(&(0u8, &[] as &[u8]))?
        } else {
            encode(&(1u8, envelope))?
        };
        ops.push(put(identity::tree_key(collection, field)?, pointer));
    }
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(segments) = segments {
        use crate::storage::spatial_segment_ext::SpatialSegmentWrite;
        for (collection, field) in &capture.removed_trees {
            segments
                .delete_spatial_segment(collection, field)
                .await
                .map_err(NodeDbError::from)?;
        }
        let trees: Vec<_> = capture
            .dirty_checkpoints
            .iter()
            .zip(&envelopes)
            .map(|((collection, field, _), bytes)| SpatialSegmentWrite {
                collection,
                field,
                bytes,
            })
            .collect();
        return segments
            .write_spatial_checkpoint(&trees, &ops)
            .await
            .map_err(NodeDbError::from);
    }
    storage.batch_write(&ops).await.map_err(NodeDbError::from)
}

#[cfg(test)]
pub(crate) async fn flush_spatial<S: StorageEngine>(
    storage: &S,
    checkpoints: &[(String, String, Vec<u8>)],
    doc_to_entry: &HashMap<DocKey, u64>,
    next_id: u64,
) -> NodeDbResult<()> {
    let mut owners = HashSet::with_capacity(checkpoints.len());
    for (collection, field, _) in checkpoints {
        if !owners.insert((collection.as_str(), field.as_str())) {
            return Err(identity::invalid(CATALOG_KEY, "duplicate index identity"));
        }
    }
    if next_id == 0 {
        return Err(identity::invalid(
            NEXT_ID_KEY,
            "entry counter is unassigned",
        ));
    }
    let mut documents = HashMap::<_, Vec<_>>::with_capacity(owners.len());
    for ((collection, field, document), entry) in doc_to_entry {
        let owner = (collection.as_str(), field.as_str());
        if !owners.contains(&owner) || *entry == 0 || *entry >= next_id {
            return Err(identity::invalid(
                CATALOG_KEY,
                "document map or next entry counter disagrees with checkpoint",
            ));
        }
        documents
            .entry(owner)
            .or_default()
            .push((document.as_str(), *entry));
    }
    #[cfg(not(target_arch = "wasm32"))]
    let segments = storage.as_spatial_segment_ext();
    #[cfg(not(target_arch = "wasm32"))]
    let native = segments.is_some();
    #[cfg(target_arch = "wasm32")]
    let native = false;
    let mut keys: Vec<_> = owners.into_iter().collect();
    keys.sort_unstable();
    let mut ops = vec![
        put(CATALOG_KEY.to_vec(), encode(&keys)?),
        put(NEXT_ID_KEY.to_vec(), encode(&next_id)?),
    ];
    let envelopes: Vec<_> = checkpoints
        .iter()
        .map(|(_, _, tree)| crate::storage::checksum::wrap(tree))
        .collect();
    for ((collection, field, _), envelope) in checkpoints.iter().zip(&envelopes) {
        let mut pairs = documents
            .remove(&(collection.as_str(), field.as_str()))
            .unwrap_or_default();
        pairs.sort_unstable_by(|left, right| left.0.cmp(right.0));
        ops.push(put(
            identity::docmap_key(collection, field)?,
            encode(&pairs)?,
        ));
        let pointer = if native {
            encode(&(0u8, &[] as &[u8]))?
        } else {
            encode(&(1u8, envelope))?
        };
        ops.push(put(identity::tree_key(collection, field)?, pointer));
    }
    sweep_stale(storage, &mut ops).await?;
    #[cfg(not(target_arch = "wasm32"))]
    if let Some(segments) = segments {
        use crate::storage::spatial_segment_ext::SpatialSegmentWrite;
        let trees: Vec<_> = checkpoints
            .iter()
            .zip(&envelopes)
            .map(|((collection, field, _), bytes)| SpatialSegmentWrite {
                collection,
                field,
                bytes,
            })
            .collect();
        return segments
            .write_spatial_checkpoint(&trees, &ops)
            .await
            .map_err(NodeDbError::from);
    }
    storage.batch_write(&ops).await.map_err(NodeDbError::from)
}

fn encode<T: zerompk::ToMessagePack>(value: &T) -> NodeDbResult<Vec<u8>> {
    zerompk::to_msgpack_vec(value).map_err(|error| NodeDbError::serialization("msgpack", error))
}

fn put(key: Vec<u8>, value: Vec<u8>) -> WriteOp {
    WriteOp::Put {
        ns: Namespace::Spatial,
        key,
        value,
    }
}

#[cfg(test)]
async fn sweep_stale<S: StorageEngine>(storage: &S, ops: &mut Vec<WriteOp>) -> NodeDbResult<()> {
    let written: HashSet<_> = ops
        .iter()
        .filter_map(|op| match op {
            WriteOp::Put { key, .. } => Some(key.clone()),
            _ => None,
        })
        .collect();
    for (low, high) in identity::CHECKPOINT_RANGES {
        let mut start = low.to_vec();
        loop {
            let keys = storage
                .scan_keys_range(Namespace::Spatial, Some(&start), high, 128)
                .await?;
            let Some(last) = keys.last() else {
                break;
            };
            start = last.clone();
            start.push(0);
            for key in keys {
                identity::decode_key(&key)?;
                if !written.contains(&key) {
                    ops.push(WriteOp::Delete {
                        ns: Namespace::Spatial,
                        key,
                    });
                }
            }
        }
    }
    Ok(())
}
