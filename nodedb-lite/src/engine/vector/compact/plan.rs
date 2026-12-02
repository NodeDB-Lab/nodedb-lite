// SPDX-License-Identifier: Apache-2.0

//! Which soft-deleted nodes a compaction keeps, and the graph it compacts.

use roaring::RoaringBitmap;

use crate::engine::vector::{HnswIndex, IndexIdMap, IndexSpans, VectorIndexKey};
use crate::error::LiteError;

/// The soft-deleted nodes of one index, split by whether a compaction keeps them.
pub(super) struct Tombstones {
    /// Soft-deleted nodes a retained system-time cut still reads.
    pub kept: RoaringBitmap,
    /// Soft-deleted nodes a compaction removes.
    pub removable: usize,
}

/// Split the soft-deleted nodes of `index`.
///
/// A node whose ended span no purge dropped stays: a search at a past cut reads it.
/// A node still bound to a document stays, so no binding loses its node.
/// Every other soft-deleted node goes, with or without a span or a binding.
pub(super) fn tombstones(
    index: &HnswIndex,
    key: &VectorIndexKey,
    ids: Option<&IndexIdMap>,
    spans: Option<&IndexSpans>,
) -> Result<Tombstones, LiteError> {
    let count = u32::try_from(index.len()).map_err(|_| LiteError::Corrupted {
        detail: format!(
            "vector index {key} holds {} nodes, past u32 node IDs; export and rebuild the index",
            index.len()
        ),
    })?;
    let mut kept = RoaringBitmap::new();
    let mut removable = 0;
    for node in 0..count {
        if !index.is_deleted(node) {
            continue;
        }
        let ended = spans.is_some_and(|spans| spans.ended_doc(node).is_some());
        let bound = ids.is_some_and(|ids| ids.doc_id(node).is_some());
        if ended || bound {
            kept.insert(node);
        } else {
            removable += 1;
        }
    }
    Ok(Tombstones { kept, removable })
}

/// Every soft-deleted node of `index`.
pub(super) fn deleted_nodes(index: &HnswIndex) -> RoaringBitmap {
    (0..index.len())
        .filter_map(|node| u32::try_from(node).ok())
        .filter(|&node| index.is_deleted(node))
        .collect()
}

/// Whether a node of `deleted` holds no ended span and no binding, so a compaction removes it.
pub(super) fn any_removable(
    deleted: &RoaringBitmap,
    ids: Option<&IndexIdMap>,
    spans: Option<&IndexSpans>,
) -> bool {
    deleted.iter().any(|node| {
        let ended = spans.is_some_and(|spans| spans.ended_doc(node).is_some());
        let bound = ids.is_some_and(|ids| ids.doc_id(node).is_some());
        !ended && !bound
    })
}

/// Whether some node of `index` reads its vector through an attached segment.
///
/// A graph restored from a graph-only checkpoint holds no vector of its own.
/// Its segment serves node `i` at slot `i`, so a renumbered graph cannot read it.
pub(super) fn reads_backing(index: &HnswIndex) -> bool {
    (0..index.len()).any(|node| {
        u32::try_from(node)
            .ok()
            .and_then(|node| index.get_vector_bytes(node))
            .is_some_and(<[u8]>::is_empty)
    })
}

/// A copy of `index` that holds every node's vector itself, with the same
/// node ids, links, deletions, and storage dtype.
pub(super) fn local_copy(index: &HnswIndex, key: &VectorIndexKey) -> Result<HnswIndex, LiteError> {
    let copy = HnswIndex::from_checkpoint(&index.checkpoint_to_bytes()?)?.ok_or_else(|| {
        LiteError::Corrupted {
            detail: format!(
                "vector index {key} encodes a checkpoint without its header; rebuild the index"
            ),
        }
    })?;
    if copy.dtype() == index.dtype() {
        return Ok(copy);
    }
    // A checkpoint holds f32 vectors. Re-insertion keeps node ids and deletions.
    crate::engine::vector::reconfigure::rebuild(&copy, key, index.dim(), index.params().clone())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::vector::HnswParams;

    fn graph(count: u8) -> HnswIndex {
        let mut index = HnswIndex::new(2, HnswParams::default());
        for x in 0..count {
            index.insert(vec![f32::from(x), 1.0]).unwrap();
        }
        index
    }

    #[test]
    fn ended_spans_and_bindings_keep_their_tombstones() {
        let mut index = graph(5);
        for node in [1, 2, 3, 4] {
            index.delete(node);
        }
        let key = VectorIndexKey::new("v", "");
        let mut spans = IndexSpans::default();
        spans.record_live(1, "a", 10);
        spans.end(1, "a", 20);
        spans.record_live(2, "b", 10);
        let mut ids = IndexIdMap::default();
        ids.bind("c", 3);
        let split = tombstones(&index, &key, Some(&ids), Some(&spans)).unwrap();
        assert!(split.kept.contains(1), "an ended span keeps its node");
        assert!(!split.kept.contains(2), "a live span is no retained cut");
        assert!(split.kept.contains(3), "a binding keeps its node");
        assert!(!split.kept.contains(0), "a live node is no tombstone");
        assert_eq!(split.removable, 2, "nodes 2 and 4 go");
        let none = tombstones(&index, &key, None, None).unwrap();
        assert_eq!(none.removable, 4);
        assert!(none.kept.is_empty());
        let deleted = deleted_nodes(&index);
        assert_eq!(deleted.iter().collect::<Vec<_>>(), vec![1, 2, 3, 4]);
        assert!(any_removable(&deleted, Some(&ids), Some(&spans)));
        let held: RoaringBitmap = [1, 3].into_iter().collect();
        assert!(!any_removable(&held, Some(&ids), Some(&spans)));
    }

    #[test]
    fn a_local_copy_keeps_ids_deletions_and_vectors() {
        let mut index = graph(4);
        index.delete(2);
        let restored = HnswIndex::from_checkpoint(&index.graph_checkpoint_to_bytes().unwrap())
            .unwrap()
            .unwrap();
        assert!(reads_backing(&restored));
        assert!(!reads_backing(&index));
        let copy = local_copy(&index, &VectorIndexKey::new("v", "")).unwrap();
        assert!(!reads_backing(&copy));
        assert_eq!(copy.len(), 4);
        assert!(copy.is_deleted(2));
        assert_eq!(copy.materialize_vector(3).unwrap(), vec![3.0, 1.0]);
    }
}
