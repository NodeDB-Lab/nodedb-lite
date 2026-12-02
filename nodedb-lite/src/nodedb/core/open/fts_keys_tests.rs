// SPDX-License-Identifier: Apache-2.0

//! Invalid text checkpoints preserve saved records before startup writes.

use std::collections::HashMap;

use nodedb_client::NodeDb;
use nodedb_types::{Namespace, Value, text_search::TextSearchParams};

use crate::engine::document::history::ops::versioned_put;
use crate::engine::fts::{FtsCollectionManager, checkpoint, manager::test_governor};
use crate::storage::engine::{KvPair, StorageEngine};
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

const NAMESPACES: [Namespace; 7] = [
    Namespace::Meta,
    Namespace::Crdt,
    Namespace::LoroState,
    Namespace::DocumentHistory,
    Namespace::LatestVersion,
    Namespace::Vector,
    Namespace::Fts,
];

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

fn index_key(tag: u8, collection: &[u8], field: &[u8]) -> Vec<u8> {
    let mut key = b"\xFFfts".to_vec();
    key.push(tag);
    for component in [collection, field] {
        key.extend_from_slice(&u32::try_from(component.len()).unwrap().to_be_bytes());
        key.extend_from_slice(component);
    }
    key
}

struct InvalidCheckpoint {
    key: Vec<u8>,
    value: Vec<u8>,
}

fn invalid_checkpoints() -> Vec<InvalidCheckpoint> {
    let mut short = index_key(0x10, b"orphan", b"body");
    short.pop();
    let mut long = index_key(0x10, b"orphan", b"body");
    long.push(0);
    let mut trailing_catalog =
        zerompk::to_msgpack_vec(&vec![("retained".to_owned(), "body".to_owned())]).unwrap();
    trailing_catalog.push(0);
    vec![
        InvalidCheckpoint {
            key: b"fts:_collections".to_vec(),
            value: vec![0x90],
        },
        InvalidCheckpoint {
            key: b"fts:orphan:body:doclens".to_vec(),
            value: vec![0x90],
        },
        InvalidCheckpoint {
            key: b"\xFFfts\xFF".to_vec(),
            value: Vec::new(),
        },
        InvalidCheckpoint {
            key: short,
            value: vec![0x90],
        },
        InvalidCheckpoint {
            key: long,
            value: vec![0x90],
        },
        InvalidCheckpoint {
            key: index_key(0x10, &[0xFF], b"body"),
            value: vec![0x90],
        },
        InvalidCheckpoint {
            key: b"\xFFfts\x00".to_vec(),
            value: vec![0xC1],
        },
        InvalidCheckpoint {
            key: b"\xFFfts\x00".to_vec(),
            value: trailing_catalog,
        },
        InvalidCheckpoint {
            key: b"\xFFfts\x01".to_vec(),
            value: vec![0xC1],
        },
        InvalidCheckpoint {
            key: b"\xFFfts\x02".to_vec(),
            value: vec![0xFF],
        },
        InvalidCheckpoint {
            key: b"fts:_seg_idx:orphan:body".to_vec(),
            value: Vec::new(),
        },
    ]
}

async fn write_checkpoint<S: StorageEngine>(
    storage: &S,
    manager: &FtsCollectionManager,
) -> Vec<String> {
    let (indices, surrogates, next) = manager.checkpoint_data();
    let (ops, segments) = checkpoint::serialize_fts(indices, surrogates, next).unwrap();
    let names = segments
        .iter()
        .map(|(key, _)| checkpoint::format::segment_name(key).unwrap())
        .collect();
    checkpoint::write_serialized_fts(storage, ops, segments)
        .await
        .unwrap();
    checkpoint::persist_checkpoint_complete(storage, &manager.declaration_revisions())
        .await
        .unwrap();
    names
}

#[derive(Debug, PartialEq)]
struct Snapshot {
    records: Vec<Vec<KvPair>>,
    segments: Vec<(String, Option<Box<[u8]>>)>,
}

async fn snapshot<S: StorageEngine>(storage: &S, names: &[String]) -> Snapshot {
    let mut records = Vec::new();
    for namespace in NAMESPACES {
        let mut entries = storage.scan_prefix(namespace, b"").await.unwrap();
        entries.sort();
        records.push(entries);
    }
    let mut segments = Vec::new();
    if let Some(segment_storage) = storage.as_fts_segment_ext() {
        for name in names {
            let bytes = segment_storage.open_fts_segment(name).await.unwrap();
            segments.push((name.clone(), bytes));
        }
    }
    Snapshot { records, segments }
}

async fn assert_open_preserves_records<S: StorageEngine + Clone>(
    storage: &S,
    invalid: &InvalidCheckpoint,
    complete: bool,
) -> (Snapshot, Vec<String>) {
    let mut manager = FtsCollectionManager::new(test_governor());
    manager
        .index_document_fields(
            "retained",
            "row",
            &HashMap::from([("body".into(), Value::String("savedtoken".into()))]),
        )
        .unwrap();
    let names = write_checkpoint(storage, &manager).await;
    for namespace in [Namespace::Meta, Namespace::Crdt, Namespace::LoroState] {
        storage
            .put(namespace, b"sentinel", b"saved bytes")
            .await
            .unwrap();
    }
    versioned_put(storage, "retained", "row", b"history bytes", 9, None, None)
        .await
        .unwrap();
    if !complete {
        checkpoint::persist_checkpoint_incomplete(storage)
            .await
            .unwrap();
    }
    storage
        .put(Namespace::Fts, &invalid.key, &invalid.value)
        .await
        .unwrap();
    let before = snapshot(storage, &names).await;

    let error = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .err()
        .expect("invalid text artifacts must fail before startup writes");
    let message = error.to_string();
    assert!(message.contains("FTS"), "{message}");
    assert!(
        message.contains(&format!("{:02X?}", invalid.key)),
        "{message}"
    );
    assert!(message.contains("export and rebuild"), "{message}");
    assert_eq!(snapshot(storage, &names).await, before);
    (before, names)
}

#[tokio::test]
async fn invalid_fts_artifacts_preserve_all_records_on_memory_open() {
    for complete in [true, false] {
        for invalid in invalid_checkpoints() {
            let storage = PagedbStorageMem::open_in_memory().await.unwrap();
            assert_open_preserves_records(&storage, &invalid, complete).await;
        }
    }
}

#[tokio::test]
async fn invalid_fts_artifacts_preserve_all_records_after_disk_reopen() {
    for complete in [true, false] {
        for invalid in invalid_checkpoints() {
            let directory = tempfile::tempdir().unwrap();
            let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
                .await
                .unwrap();
            let (before, names) = assert_open_preserves_records(&storage, &invalid, complete).await;
            drop(storage);

            let reopened = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
                .await
                .unwrap();
            assert_eq!(snapshot(&reopened, &names).await, before);
        }
    }
}

#[tokio::test]
async fn empty_canonical_text_checkpoint_allows_open() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let manager = FtsCollectionManager::new(test_governor());
    write_checkpoint(&storage, &manager).await;
    let before = storage.scan_prefix(Namespace::Fts, b"").await.unwrap();
    assert!(!before.is_empty());
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    assert_eq!(
        storage.scan_prefix(Namespace::Fts, b"").await.unwrap(),
        before
    );
    db.shutdown().await;
}

#[tokio::test]
async fn canonical_text_colon_pairs_restore_distinct_search_results() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let mut manager = FtsCollectionManager::new(test_governor());
    for (collection, field, id, text) in [
        ("a", "b", "first", "firsttoken"),
        ("a:b", "body", "second", "secondtoken"),
    ] {
        manager
            .index_document_fields(
                collection,
                id,
                &HashMap::from([(field.into(), Value::String(text.into()))]),
            )
            .unwrap();
    }
    write_checkpoint(&storage, &manager).await;
    let db = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    for (collection, field, term, expected) in [
        ("a", "b", "firsttoken", vec!["first"]),
        ("a:b", "", "secondtoken", vec!["second"]),
        ("a", "b", "secondtoken", Vec::new()),
        ("a:b", "", "firsttoken", Vec::new()),
    ] {
        let hits: Vec<_> = db
            .text_search(
                collection,
                field,
                term,
                10,
                TextSearchParams::default(),
                None,
            )
            .await
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect();
        assert_eq!(hits, expected);
    }
    db.shutdown().await;
}
