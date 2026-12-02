// SPDX-License-Identifier: Apache-2.0

use super::super::format::{PostingsBlob, posting_key};
use super::super::test_storage::KvOnly;
use super::super::{serialize_fts, write_serialized_fts};
use super::*;
use crate::PagedbStorageMem;
use crate::engine::fts::manager::{FtsCollectionManager, test_governor};
use crate::storage::engine::StorageEngine;
use nodedb_types::{Value, text_search::TextSearchParams};

fn source_manager() -> FtsCollectionManager {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager.set_collection_analyzer("a", "german").unwrap();
    manager.set_collection_fuzzy("a", true).unwrap();
    manager
        .index_document_fields(
            "a",
            "left",
            &HashMap::from([("b".into(), Value::String("Datenbanken schnell".into()))]),
        )
        .unwrap();
    manager
        .index_document_fields(
            "a:b",
            "right",
            &HashMap::from([("body".into(), Value::String("neighbortoken".into()))]),
        )
        .unwrap();
    manager
        .index_document_fields(
            "\0文",
            "unicode",
            &HashMap::from([("a:b\0".into(), Value::String("unicodetoken".into()))]),
        )
        .unwrap();
    manager
}

async fn capture<S: StorageEngine>(storage: &S, manager: &FtsCollectionManager) {
    let (indices, ids, next) = manager.checkpoint_data();
    let (ops, segments) = serialize_fts(indices, ids, next).unwrap();
    write_serialized_fts(storage, ops, segments).await.unwrap();
}

fn check_restored(restored: RestoredFts) {
    let key = FtsIndexKey::new("a", "b");
    let index = restored.indices.get(&key).unwrap();
    assert_eq!(
        index.get_collection_analyzer(0, 0, "a").unwrap().as_deref(),
        Some("german")
    );
    assert!(index.get_collection_fuzzy(0, 0, "a").unwrap());
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .load_checkpoint(
            restored.indices,
            restored.id_to_surrogate,
            restored.surrogate_to_id,
            restored.next_surrogate,
        )
        .unwrap();
    let params = TextSearchParams::default();
    assert_eq!(
        manager.search("a", "b", "Datenbank", 10, &params).unwrap()[0].doc_id,
        "left"
    );
    assert_eq!(
        manager
            .search("a:b", "", "neighbortoken", 10, &params)
            .unwrap()[0]
            .doc_id,
        "right"
    );
    assert!(
        manager
            .search("a", "b", "neighbortoken", 10, &params)
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        manager
            .search("\0文", "a:b\0", "unicodetoken", 10, &params)
            .unwrap()[0]
            .doc_id,
        "unicode"
    );
    manager.drop_collection("a").unwrap();
    assert_eq!(
        manager
            .search("a:b", "", "neighbortoken", 10, &params)
            .unwrap()[0]
            .doc_id,
        "right"
    );
}

#[tokio::test]
async fn kv_checkpoint_restores_exact_scopes_and_collection_config_once() {
    let storage = KvOnly::new().await;
    capture(&storage, &source_manager()).await;
    storage.reads.lock().unwrap().clear();
    let restored = restore_fts(&storage, test_governor()).await.unwrap();
    assert!(!restored.indices.is_empty());
    assert!(restored.per_field_layout);
    assert!(
        storage
            .reads
            .lock()
            .unwrap()
            .values()
            .all(|&count| count == 1)
    );
    check_restored(restored);
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn native_checkpoint_restores_exact_scopes_and_collection_config() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    capture(&storage, &source_manager()).await;
    check_restored(restore_fts(&storage, test_governor()).await.unwrap());
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn interrupted_native_checkpoint_validates_orphans_without_hydration() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let identity = FtsIndexKey::new("orphan:文", "a\0b");
    let name = segment_name(&identity).unwrap();
    let blob: PostingsBlob = vec![("term".into(), vec![(1, 1, 1, vec![0])])];
    storage
        .as_fts_segment_ext()
        .unwrap()
        .write_fts_segment(&name, &zerompk::to_msgpack_vec(&blob).unwrap())
        .await
        .unwrap();
    let before = storage.scan_prefix(Namespace::Fts, b"").await.unwrap();
    let governor = test_governor();
    let restored = restore_fts_with_mode(&storage, Arc::clone(&governor), false)
        .await
        .unwrap();
    assert!(restored.indices.is_empty());
    assert!(
        storage
            .get(Namespace::Fts, COLLECTIONS_KEY)
            .await
            .unwrap()
            .is_none()
    );
    assert!(governor.snapshot().iter().all(|usage| usage.allocated == 0));
    assert_eq!(
        storage.scan_prefix(Namespace::Fts, b"").await.unwrap(),
        before
    );
}

#[tokio::test]
async fn validation_checks_malformed_keys_after_multiple_pages() {
    let storage = KvOnly::new().await;
    let identity = FtsIndexKey::new("orphan", "");
    let bytes = zerompk::to_msgpack_vec(&vec![(1u32, 1u32, 1u8, vec![0u32])]).unwrap();
    for position in 0..270 {
        storage
            .put(
                Namespace::Fts,
                &posting_key(&identity, &format!("term{position:03}")).unwrap(),
                &bytes,
            )
            .await
            .unwrap();
    }
    let malformed = b"\xFFfts\xFF";
    storage
        .put(Namespace::Fts, malformed, b"retained evidence")
        .await
        .unwrap();
    let error = restore_fts_with_mode(&storage, test_governor(), false)
        .await
        .err()
        .unwrap()
        .to_string();
    assert!(error.contains(&format!("{malformed:02X?}")), "{error}");
    assert!(storage.pages.load(std::sync::atomic::Ordering::Relaxed) >= 3);
    assert_eq!(
        storage
            .get(Namespace::Fts, malformed)
            .await
            .unwrap()
            .unwrap(),
        b"retained evidence"
    );
}

#[tokio::test]
async fn incomplete_validation_rejects_trailing_and_invalid_posting_payloads() {
    let storage = KvOnly::new().await;
    let key = posting_key(&FtsIndexKey::new("c", "f"), "term").unwrap();
    let mut trailing = zerompk::to_msgpack_vec(&vec![(1u32, 1u32, 1u8, vec![0u32])]).unwrap();
    trailing.push(0);
    let duplicate = zerompk::to_msgpack_vec(&vec![(1u32, 2u32, 1u8, vec![0u32, 0u32])]).unwrap();
    for bytes in [trailing, duplicate, vec![0xC1]] {
        storage.put(Namespace::Fts, &key, &bytes).await.unwrap();
        let error = restore_fts_with_mode(&storage, test_governor(), false)
            .await
            .err()
            .unwrap()
            .to_string();
        assert!(error.contains(&format!("{key:02X?}")), "{error}");
        assert_eq!(
            storage.get(Namespace::Fts, &key).await.unwrap().unwrap(),
            bytes
        );
    }
}

#[tokio::test]
async fn complete_replacement_retires_absent_indexes_and_terms() {
    let storage = KvOnly::new().await;
    let mut manager = source_manager();
    capture(&storage, &manager).await;
    manager.drop_collection("a").unwrap();
    manager
        .index_document("a:b", "right", "replacementtoken")
        .unwrap();
    capture(&storage, &manager).await;
    let restored = restore_fts(&storage, test_governor()).await.unwrap();
    assert!(
        restored
            .indices
            .keys()
            .all(|identity| identity.collection() != "a")
    );
    let index = restored.indices.get(&FtsIndexKey::new("a:b", "")).unwrap();
    assert!(
        index
            .memtable()
            .get_postings(0, 0, FtsIndexKey::new("a:b", "").scope(), "neighbortoken")
            .is_empty()
    );
    assert!(
        !index
            .memtable()
            .get_postings(
                0,
                0,
                FtsIndexKey::new("a:b", "").scope(),
                "replacementtoken"
            )
            .is_empty()
    );
}

#[tokio::test]
async fn trusted_catalog_requires_its_metadata_and_postings() {
    let storage = KvOnly::new().await;
    capture(&storage, &source_manager()).await;
    let key = doclens_key(&FtsIndexKey::new("a", "b")).unwrap();
    storage.delete(Namespace::Fts, &key).await.unwrap();
    assert!(restore_fts(&storage, test_governor()).await.is_err());
    restore_fts_with_mode(&storage, test_governor(), false)
        .await
        .unwrap();
}

#[tokio::test]
async fn released_surrogates_round_trip_as_gaps() {
    let storage = KvOnly::new().await;
    let mut manager = FtsCollectionManager::new(test_governor());
    for (id, text) in [("a", "alpha"), ("b", "beta"), ("c", "gamma")] {
        let body = Value::Object(HashMap::from([("body".into(), Value::String(text.into()))]));
        let (prepared, _) = manager
            .prepare_collection_documents(
                "docs",
                &[(id, Some(body))],
                crate::engine::fts::manager::TextStamp::UNVERSIONED,
            )
            .unwrap();
        manager.publish_collection_documents(prepared).unwrap();
    }
    let (prepared, _) = manager
        .prepare_collection_documents(
            "docs",
            &[("b", None)],
            crate::engine::fts::manager::TextStamp::UNVERSIONED,
        )
        .unwrap();
    manager.publish_collection_documents(prepared).unwrap();
    capture(&storage, &manager).await;

    let restored = restore_fts(&storage, test_governor()).await.unwrap();
    assert_eq!(
        restored.id_to_surrogate,
        HashMap::from([("a".to_owned(), 1), ("c".to_owned(), 3)])
    );
    assert_eq!(restored.next_surrogate, 4);
    let mut reopened = FtsCollectionManager::new(test_governor());
    reopened
        .load_checkpoint(
            restored.indices,
            restored.id_to_surrogate,
            restored.surrogate_to_id,
            restored.next_surrogate,
        )
        .unwrap();
    let params = TextSearchParams::default();
    assert_eq!(
        reopened
            .search("docs", "body", "gamma", 10, &params)
            .unwrap()[0]
            .doc_id,
        "c"
    );
    assert!(
        reopened
            .search("docs", "", "beta", 10, &params)
            .unwrap()
            .is_empty()
    );
    let body = Value::Object(HashMap::from([(
        "body".into(),
        Value::String("beta".into()),
    )]));
    let (prepared, _) = reopened
        .prepare_collection_documents(
            "docs",
            &[("b", Some(body))],
            crate::engine::fts::manager::TextStamp::UNVERSIONED,
        )
        .unwrap();
    reopened.publish_collection_documents(prepared).unwrap();
    let (_, ids, next) = reopened.checkpoint_data();
    assert_eq!(ids["b"], 4, "a released number is never reused");
    assert_eq!(next, 5);
}

#[tokio::test]
async fn surrogate_maps_outside_the_counter_are_refused() {
    for (ids, next) in [
        (vec![("a".to_owned(), 1u32)], 0u32),
        (vec![("a".to_owned(), 3)], 3),
        (vec![("a".to_owned(), 0)], 3),
        (vec![("a".to_owned(), 1), ("b".to_owned(), 1)], 3),
    ] {
        let storage = KvOnly::new().await;
        let state = FtsSurrogateState {
            id_to_surrogate: ids,
            next_surrogate: next,
        };
        storage
            .put(
                Namespace::Fts,
                SURROGATES_KEY,
                &zerompk::to_msgpack_vec(&state).unwrap(),
            )
            .await
            .unwrap();
        assert!(
            restore_fts_with_mode(&storage, test_governor(), false)
                .await
                .is_err(),
            "next {next}"
        );
    }
}

#[tokio::test]
async fn an_id_held_only_by_history_leaves_on_restore() {
    let storage = KvOnly::new().await;
    let mut manager = FtsCollectionManager::new(test_governor());
    let body =
        |text: &str| Value::Object(HashMap::from([("body".into(), Value::String(text.into()))]));
    for (id, row, ordinal) in [
        ("live", Some(body("alpha")), 10),
        ("ended", Some(body("beta")), 10),
        ("ended", None, 20),
    ] {
        let (prepared, _) = manager
            .prepare_collection_documents(
                "docs",
                &[(id, row)],
                crate::engine::fts::manager::TextStamp::kept(ordinal),
            )
            .unwrap();
        manager.publish_collection_documents(prepared).unwrap();
    }
    let (_, ids, next) = manager.checkpoint_data();
    assert!(
        ids.contains_key("ended"),
        "the ended version holds the id before the flush"
    );
    capture(&storage, &manager).await;

    let restored = restore_fts(&storage, test_governor()).await.unwrap();
    let mut reopened = FtsCollectionManager::new(test_governor());
    reopened
        .load_checkpoint(
            restored.indices,
            restored.id_to_surrogate,
            restored.surrogate_to_id,
            restored.next_surrogate,
        )
        .unwrap();
    let (_, ids, restored_next) = reopened.checkpoint_data();
    assert!(!ids.contains_key("ended"));
    assert!(ids.contains_key("live"));
    assert_eq!(restored_next, next, "the counter keeps its value");
}
