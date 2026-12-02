// SPDX-License-Identifier: Apache-2.0

//! Bounded, namespaced key enumeration without value reads.

use nodedb_types::Namespace;
use pagedb::ReadTxn;
use pagedb::vfs::Vfs;

use super::reader::ReadSlot;
use crate::error::LiteError;
use crate::storage::pagedb_storage::keys::{ns_end, prefix_key};
use crate::storage::pagedb_storage::types::PagedbStorage;

impl<V: Vfs + Clone + 'static> PagedbStorage<V> {
    pub(super) async fn scan_range_keys(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        scan_range_keys_in_txn(txn, ns, start, end, limit).await
    }
}

/// At most `limit` keys where `start <= key < end` in `ns`, read through `txn`.
pub(super) async fn scan_range_keys_in_txn<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    ns: Namespace,
    start: Option<&[u8]>,
    end: Option<&[u8]>,
    limit: usize,
) -> Result<Vec<Vec<u8>>, LiteError> {
    let start_key = prefix_key(ns, start.unwrap_or_default());
    let end_key = end.map_or_else(|| ns_end(ns), |key| prefix_key(ns, key));
    let keys = txn
        .scan_keys(Some(&start_key), Some(&end_key), limit)
        .await
        .map_err(LiteError::from)?;
    Ok(keys
        .into_iter()
        .map(|mut key| {
            if !key.is_empty() {
                key.remove(0);
            }
            key
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::engine::StorageEngine;
    use crate::storage::pagedb_storage::PagedbStorageMem;

    async fn binary_keys() -> (PagedbStorageMem, Vec<Vec<u8>>) {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        let keys: Vec<Vec<u8>> = [
            b"".as_slice(),
            b"\0",
            b"\0\0",
            b"\0\xff",
            b"a",
            b"a\0",
            b"\xff",
            b"\xff\xff",
        ]
        .into_iter()
        .map(<[u8]>::to_vec)
        .collect();
        for key in &keys {
            storage.put(Namespace::Graph, key, b"value").await.unwrap();
            storage
                .put(Namespace::Vector, key, b"other namespace")
                .await
                .unwrap();
        }
        (storage, keys)
    }

    #[tokio::test]
    async fn key_ranges_preserve_binary_order_and_namespace_bounds() {
        let (storage, keys) = binary_keys().await;
        assert_eq!(
            storage
                .scan_keys_range(Namespace::Graph, None, None, usize::MAX)
                .await
                .unwrap(),
            keys
        );
        assert_eq!(
            storage
                .scan_keys_range(Namespace::Vector, None, None, 3)
                .await
                .unwrap(),
            keys[..3]
        );
        assert_eq!(
            storage
                .scan_keys_range(Namespace::Graph, Some(b"\0"), Some(b"a"), 20)
                .await
                .unwrap(),
            keys[1..4]
        );
        assert_eq!(
            storage
                .scan_keys_range(Namespace::Graph, None, Some(b"\0"), 20)
                .await
                .unwrap(),
            keys[..1]
        );
        assert_eq!(
            storage
                .scan_keys_range(Namespace::Graph, Some(b"\xff"), None, 20)
                .await
                .unwrap(),
            keys[6..]
        );
    }

    #[tokio::test]
    async fn empty_ranges_and_zero_limits_return_no_keys() {
        let (storage, _) = binary_keys().await;
        for (start, end, limit) in [
            (None, None, 0),
            (Some(b"a".as_slice()), Some(b"a".as_slice()), 20),
            (Some(b"z".as_slice()), Some(b"a".as_slice()), 20),
            (None, Some(b"".as_slice()), 20),
        ] {
            assert!(
                storage
                    .scan_keys_range(Namespace::Graph, start, end, limit)
                    .await
                    .unwrap()
                    .is_empty()
            );
        }
        assert!(
            storage
                .scan_keys_range(Namespace::Crdt, None, None, 20)
                .await
                .unwrap()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn key_pages_resume_after_last_key_without_skipping_extensions() {
        let (storage, keys) = binary_keys().await;
        let mut start = None;
        let mut seen = Vec::new();
        loop {
            let batch = storage
                .scan_keys_range(Namespace::Graph, start.as_deref(), None, 2)
                .await
                .unwrap();
            assert!(batch.len() <= 2);
            let Some(last) = batch.last() else {
                break;
            };
            let mut next = last.clone();
            next.push(0);
            start = Some(next);
            seen.extend(batch);
        }
        assert_eq!(seen, keys);
    }
}
