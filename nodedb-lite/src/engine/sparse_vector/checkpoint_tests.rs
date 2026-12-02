// SPDX-License-Identifier: Apache-2.0

use nodedb_types::SparseVector;

use super::*;
use crate::PagedbStorageMem;

fn index(dimension: u32) -> SparseInvertedIndex {
    let mut index = SparseInvertedIndex::new();
    index.insert(
        "row",
        &SparseVector::from_entries(vec![(dimension, 1.0)]).unwrap(),
    );
    index
}

#[tokio::test]
async fn checkpoint_round_trip_keeps_colon_pairs_and_special_names_distinct() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let mut indices = HashMap::new();
    for (dimension, (collection, field)) in [("a", "b:c"), ("a:b", "c"), ("", ""), ("文\0", "😀\0")]
        .into_iter()
        .enumerate()
    {
        indices.insert(
            SparseIndexKey::new(collection, field),
            index(dimension as u32),
        );
    }
    write_serialized_sparse(&storage, serialize_sparse(&indices).unwrap())
        .await
        .unwrap();
    let restored = restore_sparse(&storage).await.unwrap().unwrap();
    assert_eq!(restored.len(), indices.len());
    for (key, index) in &indices {
        assert_eq!(restored[key].documents(), index.documents());
    }
}

#[tokio::test]
async fn replacement_retires_absent_blobs_and_preserves_dense_keys() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    storage
        .put(Namespace::Vector, b"dense:other", b"unchanged")
        .await
        .unwrap();
    let retained = SparseIndexKey::new("a", "b:c");
    let retired = SparseIndexKey::new("a:b", "c");
    let mut indices = HashMap::from([(retained.clone(), index(1)), (retired.clone(), index(2))]);
    write_serialized_sparse(&storage, serialize_sparse(&indices).unwrap())
        .await
        .unwrap();
    indices.remove(&retired);
    write_serialized_sparse(&storage, serialize_sparse(&indices).unwrap())
        .await
        .unwrap();
    assert!(
        storage
            .get(Namespace::Vector, &retired.documents_key().unwrap())
            .await
            .unwrap()
            .is_none()
    );
    let restored = restore_sparse(&storage).await.unwrap().unwrap();
    assert_eq!(restored.len(), 1);
    assert_eq!(
        restored[&retained].documents(),
        indices[&retained].documents()
    );
    assert_eq!(
        storage
            .get(Namespace::Vector, b"dense:other")
            .await
            .unwrap(),
        Some(b"unchanged".to_vec())
    );
    write_serialized_sparse(&storage, serialize_sparse(&HashMap::new()).unwrap())
        .await
        .unwrap();
    assert!(restore_sparse(&storage).await.unwrap().unwrap().is_empty());
    assert_eq!(
        storage
            .scan_prefix(Namespace::Vector, PREFIX)
            .await
            .unwrap(),
        vec![(MARKER_KEY.to_vec(), Vec::new())]
    );
}

#[tokio::test]
async fn absent_checkpoint_differs_from_completed_empty_checkpoint() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    assert!(restore_sparse(&storage).await.unwrap().is_none());
    write_serialized_sparse(&storage, serialize_sparse(&HashMap::new()).unwrap())
        .await
        .unwrap();
    assert!(restore_sparse(&storage).await.unwrap().unwrap().is_empty());
}

#[tokio::test]
async fn checkpoint_restore_and_replacement_cover_multiple_key_pages() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let indices: HashMap<_, _> = (0..270)
        .map(|i| (SparseIndexKey::new("c", &format!("f{i}")), index(i)))
        .collect();
    write_serialized_sparse(&storage, serialize_sparse(&indices).unwrap())
        .await
        .unwrap();
    let restored = restore_sparse(&storage).await.unwrap().unwrap();
    assert_eq!(restored.len(), indices.len());
    for (key, index) in &indices {
        assert_eq!(restored[key].documents(), index.documents());
    }
    write_serialized_sparse(&storage, serialize_sparse(&HashMap::new()).unwrap())
        .await
        .unwrap();
    assert_eq!(
        storage
            .scan_prefix(Namespace::Vector, PREFIX)
            .await
            .unwrap(),
        vec![(MARKER_KEY.to_vec(), Vec::new())]
    );
}
