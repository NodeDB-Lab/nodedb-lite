// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use nodedb_types::{SparseVector, Value};

use super::super::checkpoint::{restore_sparse, serialize_sparse};
use super::super::manager::SparseVectorManager;
use crate::PagedbStorageMem;
use crate::storage::engine::StorageEngine;

fn vector(entries: &[(u32, f32)]) -> SparseVector {
    SparseVector::from_entries(entries.to_vec()).expect("sparse vector")
}

fn row(field: &str, literal: &str) -> Value {
    Value::Object(HashMap::from([(
        field.to_owned(),
        Value::String(literal.to_owned()),
    )]))
}

fn hits(manager: &SparseVectorManager, collection: &str, field: &str, dim: u32) -> Vec<String> {
    manager
        .search(collection, field, &vector(&[(dim, 1.0)]), 10)
        .into_iter()
        .map(|hit| hit.doc_id)
        .collect()
}

#[test]
fn discarded_sparse_candidate_preserves_postings_and_index_keys() {
    let mut manager = SparseVectorManager::new();
    manager.index_document("docs", "emb", "old", &vector(&[(1, 1.0)]));
    let mut candidate = manager
        .prepare_document_changes("docs", &[("old", Some(row("new_field", "{2: 1}")))])
        .expect("prepare");
    assert!(!candidate.take_writes().is_empty());
    drop(candidate);
    assert_eq!(manager.index_count(), 1);
    assert_eq!(hits(&manager, "docs", "emb", 1), ["old"]);
    assert!(hits(&manager, "docs", "new_field", 2).is_empty());
}

#[test]
fn sparse_publication_preserves_unrelated_manual_writes_and_removes_stale_fields() {
    let mut manager = SparseVectorManager::new();
    manager.index_document("docs", "old_field", "changed", &vector(&[(1, 1.0)]));
    let candidate = manager
        .prepare_document_changes("docs", &[("changed", Some(row("emb", "{2: 3}")))])
        .expect("prepare");
    manager.index_document("docs", "manual", "untouched", &vector(&[(9, 1.0)]));
    manager.index_document("other", "manual", "untouched", &vector(&[(9, 1.0)]));
    manager.index_document("docs", "late", "changed", &vector(&[(8, 1.0)]));
    manager.publish_document_changes(candidate);
    assert!(hits(&manager, "docs", "old_field", 1).is_empty());
    assert!(hits(&manager, "docs", "late", 8).is_empty());
    assert_eq!(hits(&manager, "docs", "emb", 2), ["changed"]);
    assert_eq!(hits(&manager, "docs", "manual", 9), ["untouched"]);
    assert_eq!(hits(&manager, "other", "manual", 9), ["untouched"]);
}

#[tokio::test]
async fn sparse_checkpoint_changes_preserve_global_keys_and_replace_only_affected_blobs() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let mut manager = SparseVectorManager::new();
    manager.index_document("docs", "old_field", "changed", &vector(&[(1, 1.0)]));
    manager.index_document("other", "manual", "untouched", &vector(&[(9, 1.0)]));
    let initial = serialize_sparse(manager.checkpoint_data()).expect("checkpoint");
    storage.batch_write(&initial).await.expect("initial batch");
    let mut candidate = manager
        .prepare_document_changes("docs", &[("changed", Some(row("new_field", "{2: 3}")))])
        .expect("prepare");
    let mut writes = manager
        .stage_source_checkpoint(&[], candidate.index_keys())
        .expect("shared checkpoint");
    writes.extend(candidate.take_writes());
    assert_eq!(writes.len(), 3, "global keys and two affected fields");
    storage.batch_write(&writes).await.expect("source batch");
    let mut restored = SparseVectorManager::new();
    restored.load_checkpoint(
        restore_sparse(&storage)
            .await
            .expect("restore")
            .expect("checkpoint"),
    );
    assert!(hits(&restored, "docs", "old_field", 1).is_empty());
    assert_eq!(hits(&restored, "docs", "new_field", 2), ["changed"]);
    assert_eq!(hits(&restored, "other", "manual", 9), ["untouched"]);
    assert_eq!(hits(&manager, "docs", "old_field", 1), ["changed"]);
    manager.publish_document_changes(candidate);
    assert_eq!(hits(&manager, "docs", "new_field", 2), ["changed"]);
}

#[tokio::test]
async fn sparse_checkpoint_deletions_restore_empty_without_resurrecting_prior_postings() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let mut manager = SparseVectorManager::new();
    manager.index_document("docs", "emb", "deleted", &vector(&[(1, 1.0)]));
    manager.index_document("docs", "emb", "manual", &vector(&[(9, 1.0)]));
    storage
        .batch_write(&serialize_sparse(manager.checkpoint_data()).expect("checkpoint"))
        .await
        .expect("initial batch");
    let mut candidate = manager
        .prepare_document_changes("docs", &[("deleted", None)])
        .expect("prepare");
    let mut writes = manager
        .stage_source_checkpoint(&[], candidate.index_keys())
        .expect("shared checkpoint");
    writes.extend(candidate.take_writes());
    storage.batch_write(&writes).await.expect("source batch");
    let mut restored = SparseVectorManager::new();
    restored.load_checkpoint(
        restore_sparse(&storage)
            .await
            .expect("restore")
            .expect("checkpoint"),
    );
    assert!(hits(&restored, "docs", "emb", 1).is_empty());
    assert_eq!(hits(&restored, "docs", "emb", 9), ["manual"]);
    manager.publish_document_changes(candidate);
    assert!(hits(&manager, "docs", "emb", 1).is_empty());
    assert_eq!(hits(&manager, "docs", "emb", 9), ["manual"]);
}

#[test]
fn nonsparse_postimage_removes_prior_postings_without_creating_an_index() {
    let mut manager = SparseVectorManager::new();
    manager.index_document("docs", "emb", "changed", &vector(&[(1, 1.0)]));
    let candidate = manager
        .prepare_document_changes("docs", &[("changed", Some(row("emb", "ordinary text")))])
        .expect("prepare");
    manager.publish_document_changes(candidate);
    assert!(hits(&manager, "docs", "emb", 1).is_empty());
    assert_eq!(manager.index_count(), 1);
}

#[tokio::test]
async fn shared_sparse_checkpoint_unions_candidate_keys_and_captures_prerequisite_collections() {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    let mut manager = SparseVectorManager::new();
    manager.index_document("pending", "emb", "prior", &vector(&[(1, 1.0)]));
    manager.index_document("other", "manual", "untouched", &vector(&[(9, 1.0)]));
    storage
        .batch_write(&serialize_sparse(manager.checkpoint_data()).expect("checkpoint"))
        .await
        .expect("initial batch");
    manager.index_document("pending", "emb", "prior", &vector(&[(6, 1.0)]));
    let mut first = manager
        .prepare_document_changes("first", &[("a", Some(row("emb", "{2: 3}")))])
        .expect("first candidate");
    let mut second = manager
        .prepare_document_changes("second", &[("b", Some(row("features", "{3: 4}")))])
        .expect("second candidate");
    let candidate_keys: Vec<_> = first
        .index_keys()
        .iter()
        .chain(second.index_keys())
        .cloned()
        .collect();
    let mut writes = manager
        .stage_source_checkpoint(&["pending".into()], &candidate_keys)
        .expect("shared checkpoint");
    assert_eq!(writes.len(), 2, "shared keys and one prerequisite field");
    let first_writes = first.take_writes();
    let second_writes = second.take_writes();
    assert_eq!(
        first_writes.len(),
        1,
        "candidate contains its field blob only"
    );
    assert_eq!(
        second_writes.len(),
        1,
        "candidate contains its field blob only"
    );
    writes.extend(first_writes);
    writes.extend(second_writes);
    storage.batch_write(&writes).await.expect("source batch");
    let mut restored = SparseVectorManager::new();
    restored.load_checkpoint(
        restore_sparse(&storage)
            .await
            .expect("restore")
            .expect("checkpoint"),
    );
    assert_eq!(hits(&restored, "first", "emb", 2), ["a"]);
    assert_eq!(hits(&restored, "second", "features", 3), ["b"]);
    assert!(hits(&restored, "pending", "emb", 1).is_empty());
    assert_eq!(hits(&restored, "pending", "emb", 6), ["prior"]);
    assert_eq!(hits(&restored, "other", "manual", 9), ["untouched"]);
}

#[test]
fn source_checkpoint_without_sparse_candidates_or_prerequisites_emits_no_writes() {
    let mut manager = SparseVectorManager::new();
    manager.index_document("other", "manual", "untouched", &vector(&[(9, 1.0)]));
    assert!(
        manager
            .stage_source_checkpoint(&[], &[])
            .expect("checkpoint")
            .is_empty()
    );
}
