// SPDX-License-Identifier: Apache-2.0

//! Sparse checkpoint errors preserve saved records before startup writes.

use nodedb_client::NodeDb;
use nodedb_types::{Namespace, Value, document::Document};

use crate::engine::document::history::ops::versioned_put;
use crate::engine::sparse_vector::{SparseVectorManager, checkpoint};
use crate::storage::engine::{KvPair, StorageEngine, WriteOp};
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

const MARKER: &[u8] = b"sparse:\xFF\x00";
const NAMESPACES: [Namespace; 6] = [
    Namespace::Meta,
    Namespace::Crdt,
    Namespace::LoroState,
    Namespace::DocumentHistory,
    Namespace::LatestVersion,
    Namespace::Vector,
];

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

fn blob_key(collection: &str, field: &str) -> Vec<u8> {
    let mut key = b"sparse:\xFF\x01".to_vec();
    for component in [collection, field] {
        key.extend_from_slice(&u32::try_from(component.len()).unwrap().to_be_bytes());
        key.extend_from_slice(component.as_bytes());
    }
    key
}

fn document_bytes(id: &str, dimension: u32) -> Vec<u8> {
    zerompk::to_msgpack_vec(&vec![(id.to_owned(), vec![(dimension, 1.0_f32)])]).unwrap()
}

struct InvalidCheckpoint {
    key: Vec<u8>,
    value: Vec<u8>,
    marker: bool,
}

fn invalid_checkpoints() -> Vec<InvalidCheckpoint> {
    let blob = blob_key("orphan", "emb");
    let mut short_key = blob.clone();
    short_key.pop();
    let mut long_key = blob.clone();
    long_key.push(0);
    let mut trailing_payload = document_bytes("row", 1);
    trailing_payload.push(0);
    let duplicates = vec![
        ("row".to_owned(), vec![(1_u32, 1.0_f32)]),
        ("row".to_owned(), vec![(2_u32, 1.0_f32)]),
    ];
    vec![
        InvalidCheckpoint {
            key: b"sparse:_indices".to_vec(),
            value: zerompk::to_msgpack_vec(&vec!["orphan:emb"]).unwrap(),
            marker: true,
        },
        InvalidCheckpoint {
            key: b"sparse:orphan:emb:docs".to_vec(),
            value: document_bytes("row", 1),
            marker: true,
        },
        InvalidCheckpoint {
            key: short_key,
            value: document_bytes("row", 1),
            marker: true,
        },
        InvalidCheckpoint {
            key: long_key,
            value: document_bytes("row", 1),
            marker: true,
        },
        InvalidCheckpoint {
            key: blob_key("orphan", ""),
            value: document_bytes("row", 1),
            marker: true,
        },
        InvalidCheckpoint {
            key: b"sparse:\xFF\x02".to_vec(),
            value: Vec::new(),
            marker: true,
        },
        InvalidCheckpoint {
            key: MARKER.to_vec(),
            value: b"unexpected marker bytes".to_vec(),
            marker: false,
        },
        InvalidCheckpoint {
            key: blob.clone(),
            value: vec![0xC1],
            marker: true,
        },
        InvalidCheckpoint {
            key: blob.clone(),
            value: trailing_payload,
            marker: true,
        },
        InvalidCheckpoint {
            key: blob.clone(),
            value: zerompk::to_msgpack_vec(&duplicates).unwrap(),
            marker: true,
        },
        InvalidCheckpoint {
            key: blob,
            value: document_bytes("row", 1),
            marker: false,
        },
    ]
}

async fn snapshot<S: StorageEngine>(storage: &S) -> Vec<Vec<KvPair>> {
    let mut records = Vec::new();
    for namespace in NAMESPACES {
        let mut entries = storage.scan_prefix(namespace, b"").await.unwrap();
        entries.sort();
        records.push(entries);
    }
    records
}

async fn assert_open_preserves_records<S: StorageEngine + Clone>(
    storage: &S,
    invalid: &InvalidCheckpoint,
) -> Vec<Vec<KvPair>> {
    for namespace in [Namespace::Meta, Namespace::Crdt, Namespace::LoroState] {
        storage
            .put(namespace, b"sentinel", b"saved bytes")
            .await
            .unwrap();
    }
    storage
        .put(Namespace::Vector, b"hnsw:sentinel", b"dense bytes")
        .await
        .unwrap();
    versioned_put(storage, "retained", "row", b"history bytes", 9, None, None)
        .await
        .unwrap();
    if invalid.marker {
        storage.put(Namespace::Vector, MARKER, &[]).await.unwrap();
    }
    storage
        .put(Namespace::Vector, &invalid.key, &invalid.value)
        .await
        .unwrap();
    let before = snapshot(storage).await;

    let error = match NodeDbLite::open_with_config(storage.clone(), config()).await {
        Ok(_) => panic!("invalid sparse checkpoint must fail open"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(message.contains("sparse"), "{message}");
    assert!(
        message.contains(&format!("{:02X?}", invalid.key)),
        "{message}"
    );
    assert!(message.contains("export and rebuild"), "{message}");
    assert_eq!(snapshot(storage).await, before);
    before
}

#[tokio::test]
async fn invalid_sparse_checkpoints_preserve_all_records_on_memory_open() {
    for invalid in invalid_checkpoints() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        assert_open_preserves_records(&storage, &invalid).await;
    }
}

#[tokio::test]
async fn invalid_sparse_checkpoints_preserve_all_records_after_disk_reopen() {
    for invalid in invalid_checkpoints() {
        let directory = tempfile::tempdir().unwrap();
        let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        let before = assert_open_preserves_records(&storage, &invalid).await;
        drop(storage);

        let reopened = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        assert_eq!(snapshot(&reopened).await, before);
    }
}

#[tokio::test]
async fn absent_sparse_checkpoint_allows_open() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    assert!(
        db.sparse_search("docs", "emb", &[(1, 1.0)], 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        storage
            .scan_prefix(Namespace::Vector, b"sparse:")
            .await
            .unwrap(),
        [(MARKER.to_vec(), Vec::new())]
    );
    db.shutdown().await;
}

#[tokio::test]
async fn completed_empty_sparse_checkpoint_does_not_rebuild_source_fields() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    let mut document = Document::new("row");
    document.set("emb", Value::String("{1: 1.0}".into()));
    db.document_put("docs", document).await.unwrap();
    db.flush().await.unwrap();
    assert_eq!(
        db.sparse_search("docs", "emb", &[(1, 1.0)], 10)
            .await
            .unwrap()
            .len(),
        1
    );
    let empty = SparseVectorManager::new();
    let checkpoint = checkpoint::serialize_sparse(empty.checkpoint_data()).unwrap();
    checkpoint::write_serialized_sparse(&storage, checkpoint)
        .await
        .unwrap();
    crate::engine::fts::checkpoint::persist_checkpoint_incomplete(&storage)
        .await
        .unwrap();
    drop(db);

    let reopened = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    assert!(
        reopened
            .sparse_search("docs", "emb", &[(1, 1.0)], 10)
            .await
            .unwrap()
            .is_empty()
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn rebuilt_sparse_baseline_survives_one_collection_write_and_abrupt_reopen() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    for (collection, literal) in [("alpha", "{1: 1.0}"), ("beta", "{2: 1.0}")] {
        let mut document = Document::new("row");
        document.set("emb", Value::String(literal.into()));
        db.document_put(collection, document).await.unwrap();
    }
    db.flush().await.unwrap();
    drop(db);

    let checkpoint = storage
        .scan_prefix(Namespace::Vector, b"sparse:")
        .await
        .unwrap();
    assert!(!checkpoint.is_empty());
    let deletes: Vec<_> = checkpoint
        .into_iter()
        .map(|(key, _)| WriteOp::Delete {
            ns: Namespace::Vector,
            key,
        })
        .collect();
    storage.batch_write(&deletes).await.unwrap();

    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    for (collection, dimension) in [("alpha", 1), ("beta", 2)] {
        assert_eq!(
            db.sparse_search(collection, "emb", &[(dimension, 1.0)], 10)
                .await
                .unwrap(),
            [("row".to_owned(), 1.0)]
        );
    }
    assert_eq!(
        storage.get(Namespace::Vector, MARKER).await.unwrap(),
        Some(Vec::new())
    );
    let beta_key = blob_key("beta", "emb");
    let beta_baseline = storage
        .get(Namespace::Vector, &beta_key)
        .await
        .unwrap()
        .expect("the rebuilt baseline persists the untouched collection");

    let mut document = Document::new("row");
    document.set("emb", Value::String("{3: 1.0}".into()));
    db.document_put("alpha", document).await.unwrap();
    assert_eq!(
        storage.get(Namespace::Vector, &beta_key).await.unwrap(),
        Some(beta_baseline)
    );
    drop(db);

    let reopened = NodeDbLite::open_with_config(storage, config())
        .await
        .unwrap();
    assert_eq!(
        reopened
            .sparse_search("alpha", "emb", &[(3, 1.0)], 10)
            .await
            .unwrap(),
        [("row".to_owned(), 1.0)]
    );
    assert!(
        reopened
            .sparse_search("alpha", "emb", &[(1, 1.0)], 10)
            .await
            .unwrap()
            .is_empty()
    );
    assert_eq!(
        reopened
            .sparse_search("beta", "emb", &[(2, 1.0)], 10)
            .await
            .unwrap(),
        [("row".to_owned(), 1.0)]
    );
    reopened.shutdown().await;
}

#[tokio::test]
async fn canonical_sparse_colon_pairs_open_with_distinct_search_results() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    storage.put(Namespace::Vector, MARKER, &[]).await.unwrap();
    for (collection, field, id, dimension) in [("a", "b:c", "first", 1), ("a:b", "c", "second", 2)]
    {
        storage
            .put(
                Namespace::Vector,
                &blob_key(collection, field),
                &document_bytes(id, dimension),
            )
            .await
            .unwrap();
    }
    let before = storage
        .scan_prefix(Namespace::Vector, b"sparse:")
        .await
        .unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    assert_eq!(
        db.sparse_search("a", "b:c", &[(1, 1.0), (2, 1.0)], 10)
            .await
            .unwrap(),
        [("first".to_owned(), 1.0)]
    );
    assert_eq!(
        db.sparse_search("a:b", "c", &[(1, 1.0), (2, 1.0)], 10)
            .await
            .unwrap(),
        [("second".to_owned(), 1.0)]
    );
    assert_eq!(
        storage
            .scan_prefix(Namespace::Vector, b"sparse:")
            .await
            .unwrap(),
        before
    );
    db.shutdown().await;
}
