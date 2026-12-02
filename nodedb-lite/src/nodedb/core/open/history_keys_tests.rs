// SPDX-License-Identifier: Apache-2.0

//! Startup checks preserve orphaned history evidence before any identity writes.

use nodedb_types::Namespace;

use crate::engine::document::history::key::{latest_version_key, versioned_doc_key};
use crate::engine::document::history::ops::{versioned_get_current, versioned_put};
use crate::storage::engine::{KvPair, StorageEngine};
use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, PagedbStorageMem};

const NAMESPACES: [Namespace; 4] = [
    Namespace::Meta,
    Namespace::Crdt,
    Namespace::DocumentHistory,
    Namespace::LatestVersion,
];

fn config() -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        sync_enabled: false,
        ..LiteConfig::default()
    }
}

fn invalid_keys() -> Vec<(Namespace, Vec<u8>)> {
    let mut short_history = versioned_doc_key("orphan", "saved", 7).unwrap();
    short_history.pop();
    let mut long_history = versioned_doc_key("orphan", "saved", 7).unwrap();
    long_history.push(0);
    let mut long_latest = latest_version_key("orphan", "saved");
    long_latest.push(0);
    vec![
        (
            Namespace::DocumentHistory,
            b"orphan:saved:00000000000000000007".to_vec(),
        ),
        (Namespace::LatestVersion, b"orphan:saved".to_vec()),
        (Namespace::DocumentHistory, short_history),
        (Namespace::DocumentHistory, long_history),
        (Namespace::LatestVersion, long_latest),
        (
            Namespace::LatestVersion,
            b"\xFFdocorphan\x00\x02saved\x00\x01".to_vec(),
        ),
        (
            Namespace::LatestVersion,
            b"\xFFdoc\xFF\x00\x01saved\x00\x01".to_vec(),
        ),
        (Namespace::LatestVersion, b"\xFFdocorphan\x00".to_vec()),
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
    namespace: Namespace,
    key: &[u8],
) -> Vec<Vec<KvPair>> {
    // No collection metadata exists. Identity restore must not create any records.
    storage
        .put(Namespace::Meta, b"sentinel", b"meta bytes")
        .await
        .unwrap();
    storage
        .put(Namespace::Crdt, b"sentinel", b"crdt bytes")
        .await
        .unwrap();
    versioned_put(storage, "retained", "row", b"retained body", 9, None, None)
        .await
        .unwrap();
    storage
        .put(namespace, key, b"original evidence")
        .await
        .unwrap();
    let before = snapshot(storage).await;

    let error = match NodeDbLite::open_with_config(storage.clone(), config()).await {
        Ok(_) => panic!("invalid saved history identity must fail open"),
        Err(error) => error,
    };
    let message = error.to_string();
    assert!(message.contains(&format!("{namespace:?}")), "{message}");
    assert!(message.contains(&format!("{key:02X?}")), "{message}");
    assert!(message.contains("matching earlier build"), "{message}");
    assert!(message.contains("export and rebuild"), "{message}");
    assert_eq!(snapshot(storage).await, before);
    before
}

#[tokio::test]
async fn orphaned_invalid_history_keys_preserve_all_records_on_memory_open() {
    for (namespace, key) in invalid_keys() {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        assert_open_preserves_records(&storage, namespace, &key).await;
    }
}

#[tokio::test]
async fn orphaned_invalid_history_keys_preserve_all_records_after_disk_reopen() {
    for (namespace, key) in invalid_keys() {
        let directory = tempfile::tempdir().unwrap();
        let storage = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        let before = assert_open_preserves_records(&storage, namespace, &key).await;
        drop(storage);

        let reopened = PagedbStorageDefault::open(directory.path(), Encryption::Plaintext)
            .await
            .unwrap();
        assert_eq!(snapshot(&reopened).await, before);
    }
}

#[tokio::test]
async fn empty_history_namespaces_allow_open() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    for namespace in [Namespace::DocumentHistory, Namespace::LatestVersion] {
        assert!(
            storage
                .scan_prefix(namespace, b"")
                .await
                .unwrap()
                .is_empty()
        );
    }
    db.shutdown().await;
}

#[tokio::test]
async fn canonical_orphaned_colon_pairs_open_and_retain_distinct_rows() {
    let storage = PagedbStorageMem::open_in_memory().await.unwrap();
    let rows = [
        ("a", "b:c", b"first".as_slice()),
        ("a:b", "c", b"second".as_slice()),
    ];
    for (collection, id, body) in rows {
        versioned_put(&storage, collection, id, body, 17, None, None)
            .await
            .unwrap();
    }
    let before = snapshot(&storage).await;
    let db = NodeDbLite::open_with_config(storage.clone(), config())
        .await
        .unwrap();
    let after = snapshot(&storage).await;
    assert_eq!(&after[2..], &before[2..]);
    for (collection, id, body) in rows {
        let current = versioned_get_current(&storage, collection, id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(current.body, body);
    }
    db.shutdown().await;
}
