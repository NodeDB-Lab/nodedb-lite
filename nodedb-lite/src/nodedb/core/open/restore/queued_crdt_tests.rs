// SPDX-License-Identifier: Apache-2.0

//! Malformed queued mutations fail open without retiring their durable evidence.

use nodedb_types::Namespace;
use nodedb_types::error::ErrorDetails;

use crate::engine::crdt::engine::PendingDelta;
use crate::storage::engine::StorageEngine;
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

const LEGACY_QUEUE: &[u8] = b"crdt:pending_deltas";

fn invalid_blobs() -> Vec<Vec<u8>> {
    vec![
        vec![0xc1],
        zerompk::to_msgpack_vec(&17u64).unwrap(),
        zerompk::to_msgpack_vec(&vec![PendingDelta {
            mutation_id: u64::MAX,
            collection: "docs".into(),
            document_id: "saved".into(),
            delta_bytes: vec![1, 2, 3],
            seq: 0,
            valid_from_ms: None,
            valid_until_ms: None,
            interval_only: false,
            history_ordinal: None,
            local_intent: None,
        }])
        .unwrap(),
    ]
}

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: true,
        ..LiteConfig::default()
    }
}

async fn assert_open_preserves_blob<S: StorageEngine + Clone>(storage: &S, blob: &[u8]) {
    storage
        .put(Namespace::Crdt, LEGACY_QUEUE, blob)
        .await
        .unwrap();
    let error = match NodeDbLite::open_with_config(storage.clone(), config()).await {
        Ok(_) => panic!("invalid saved queue must fail open"),
        Err(error) => error,
    };
    assert!(matches!(
        error.details(),
        ErrorDetails::SegmentCorrupted { .. }
    ));
    assert_eq!(
        storage
            .get(Namespace::Crdt, LEGACY_QUEUE)
            .await
            .unwrap()
            .as_deref(),
        Some(blob)
    );
    assert!(
        storage
            .scan_prefix(Namespace::Crdt, b"delta:")
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn invalid_legacy_queues_fail_memory_open_and_preserve_exact_original_bytes() {
    for blob in invalid_blobs() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        assert_open_preserves_blob(&storage, &blob).await;
    }
}

#[tokio::test]
async fn invalid_legacy_queues_fail_disk_open_and_preserve_exact_original_bytes_after_reopen() {
    for blob in invalid_blobs() {
        let directory = tempfile::tempdir().unwrap();
        let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        assert_open_preserves_blob(&storage, &blob).await;
        drop(storage);
        let reopened = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        assert_eq!(
            reopened.get(Namespace::Crdt, LEGACY_QUEUE).await.unwrap(),
            Some(blob)
        );
    }
}

#[tokio::test]
async fn valid_empty_legacy_queue_opens_without_retiring_the_blob_during_restore() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let blob = zerompk::to_msgpack_vec(&Vec::<PendingDelta>::new()).unwrap();
    storage
        .put(Namespace::Crdt, LEGACY_QUEUE, &blob)
        .await
        .unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    assert!(db.pending_crdt_deltas().unwrap().is_empty());
    assert_eq!(
        storage.get(Namespace::Crdt, LEGACY_QUEUE).await.unwrap(),
        Some(blob)
    );
    db.shutdown().await;
}
