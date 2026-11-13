// SPDX-License-Identifier: Apache-2.0

use super::super::key::{latest_version_key, versioned_doc_key};
use super::*;
use crate::storage::{
    engine::{KvPair, WriteOp},
    pagedb_storage::PagedbStorageMem,
};
use std::sync::Mutex;

type ScanCall = (Namespace, Option<Vec<u8>>, Option<Vec<u8>>, usize);

struct KeysOnly {
    keys: Vec<(Namespace, Vec<u8>)>,
    calls: Mutex<Vec<ScanCall>>,
}

#[cfg_attr(not(target_arch = "wasm32"), async_trait::async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait::async_trait(?Send))]
impl StorageEngine for KeysOnly {
    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.calls
            .lock()
            .unwrap()
            .push((ns, start.map(Vec::from), end.map(Vec::from), limit));
        assert_eq!(limit, 128);
        assert!(end.is_none());
        let mut keys: Vec<_> = self
            .keys
            .iter()
            .filter(|(namespace, key)| {
                *namespace == ns && start.is_none_or(|start| key.as_slice() >= start)
            })
            .map(|(_, key)| key.clone())
            .collect();
        keys.sort();
        keys.truncate(limit);
        Ok(keys)
    }
    async fn get(&self, _: Namespace, _: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        panic!("payload read")
    }
    async fn put(&self, _: Namespace, _: &[u8], _: &[u8]) -> Result<(), LiteError> {
        panic!("write")
    }
    async fn delete(&self, _: Namespace, _: &[u8]) -> Result<(), LiteError> {
        panic!("write")
    }
    async fn scan_prefix_from_budgeted(
        &self,
        _: Namespace,
        _: &[u8],
        _: Option<&[u8]>,
        _: usize,
        _: usize,
    ) -> Result<crate::storage::engine::PrefixScan, LiteError> {
        panic!("payload scan")
    }
    async fn scan_prefix(&self, _: Namespace, _: &[u8]) -> Result<Vec<KvPair>, LiteError> {
        panic!("payload scan")
    }
    async fn scan_range(&self, _: Namespace, _: &[u8], _: usize) -> Result<Vec<KvPair>, LiteError> {
        panic!("payload scan")
    }
    async fn scan_range_bounded(
        &self,
        _: Namespace,
        _: Option<&[u8]>,
        _: Option<&[u8]>,
        _: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        panic!("payload scan")
    }
    async fn batch_write(&self, _: &[WriteOp]) -> Result<(), LiteError> {
        panic!("write")
    }
    async fn count(&self, _: Namespace) -> Result<u64, LiteError> {
        panic!("unbounded count")
    }
}

#[tokio::test]
async fn complete_namespaces_use_bounded_key_only_pages() {
    let mut keys = Vec::new();
    for ordinal in 0..300 {
        keys.push((
            Namespace::DocumentHistory,
            versioned_doc_key("", "\0文", ordinal).unwrap(),
        ));
        keys.push((
            Namespace::LatestVersion,
            latest_version_key("", &format!("{ordinal:03}")),
        ));
    }
    let storage = KeysOnly {
        keys,
        calls: Mutex::new(Vec::new()),
    };
    validate_storage_keys(&storage).await.unwrap();
    let calls = storage.calls.lock().unwrap();
    for namespace in [Namespace::DocumentHistory, Namespace::LatestVersion] {
        let pages: Vec<_> = calls.iter().filter(|call| call.0 == namespace).collect();
        assert_eq!(pages.len(), 4);
        assert!(pages[0].1.is_none());
        let mut sorted: Vec<_> = storage
            .keys
            .iter()
            .filter(|(ns, _)| *ns == namespace)
            .map(|(_, key)| key.clone())
            .collect();
        sorted.sort();
        for (page, index) in [(1, 127), (2, 255), (3, 299)] {
            let mut cursor = sorted[index].clone();
            cursor.push(0);
            assert_eq!(pages[page].1.as_ref(), Some(&cursor));
        }
    }
}

#[tokio::test]
async fn invalid_keys_without_metadata_retain_original_bytes() {
    for (namespace, key) in [
        (
            Namespace::DocumentHistory,
            b"c:d\x0000000000000000000100".to_vec(),
        ),
        (Namespace::LatestVersion, b"c:d".to_vec()),
        (
            Namespace::DocumentHistory,
            b"\xFFdocc\0\x02d\0\x01".to_vec(),
        ),
        (
            Namespace::LatestVersion,
            b"\xFFdoc\xFF\0\x01d\0\x01".to_vec(),
        ),
    ] {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        storage.put(namespace, &key, b"original").await.unwrap();
        let error = validate_storage_keys(&storage)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(&format!("{namespace:?}")));
        assert!(error.contains(&format!("{key:02X?}")));
        assert!(error.contains("matching earlier build"));
        assert!(error.contains("restore a valid backup"));
        assert_eq!(
            storage.get(namespace, &key).await.unwrap(),
            Some(b"original".to_vec())
        );
    }
}

#[tokio::test]
async fn later_pages_reject_malformed_keys_in_either_namespace() {
    for namespace in [Namespace::DocumentHistory, Namespace::LatestVersion] {
        let mut keys = Vec::new();
        for ordinal in 0..257 {
            let key = if namespace == Namespace::DocumentHistory {
                versioned_doc_key("a", "id", ordinal).unwrap()
            } else {
                latest_version_key("a", &format!("{ordinal:03}"))
            };
            keys.push((namespace, key));
        }
        let malformed = b"\xFFdocz\0\x02".to_vec();
        keys.push((namespace, malformed.clone()));
        let storage = KeysOnly {
            keys,
            calls: Mutex::new(Vec::new()),
        };
        let error = validate_storage_keys(&storage)
            .await
            .unwrap_err()
            .to_string();
        assert!(error.contains(&format!("{malformed:02X?}")));
        assert_eq!(
            storage
                .calls
                .lock()
                .unwrap()
                .iter()
                .filter(|call| call.0 == namespace)
                .count(),
            3
        );
    }
}
