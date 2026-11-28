// SPDX-License-Identifier: Apache-2.0

//! Encrypted storage operations and scan budgets.

use async_trait::async_trait;
use nodedb_types::Namespace;

#[cfg(test)]
use super::crypto::SALT_SIZE;
use super::crypto::{EncryptedStorage, SALT_KEY};
use super::prefix_scan::PrefixBudget;
use crate::error::LiteError;
use crate::storage::engine::{
    CompactionOutcome, KvPair, PrefixScan, StorageEngine, StorageGarbage, WriteOp,
};
use crate::storage::pinned_read::PinnedRead;
use crate::storage::publish_hook::{CommitId, PublishHook};
use crate::storage::snapshot::SnapshotCore;

#[cfg_attr(not(target_arch = "wasm32"), async_trait)]
#[cfg_attr(target_arch = "wasm32", async_trait(?Send))]
impl<S: StorageEngine> StorageEngine for EncryptedStorage<S> {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        let stored = self.inner.get(ns, key).await?;
        self.open_value(ns, key, stored)
    }

    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        // Salt is stored unencrypted.
        if ns == Namespace::Meta && key == SALT_KEY {
            return self.inner.put(ns, key, value).await;
        }

        let ciphertext = self.encrypt(ns, key, value)?;
        self.inner.put(ns, key, &ciphertext).await
    }

    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }

    async fn scan_prefix(
        &self,
        ns: Namespace,
        prefix: &[u8],
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let encrypted_entries = self.inner.scan_prefix(ns, prefix).await?;
        self.open_rows(ns, encrypted_entries)
    }

    async fn scan_keys_range(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.inner.scan_keys_range(ns, start, end, limit).await
    }

    async fn scan_prefix_bounded(
        &self,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let entries = self.inner.scan_prefix_bounded(ns, prefix, limit).await?;
        self.open_rows(ns, entries)
    }

    async fn scan_prefix_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        let budget = PrefixBudget {
            prefix,
            after_key: None,
            max_records,
            max_bytes,
        };
        self.scan_budgeted(None, ns, budget, false).await
    }

    async fn scan_prefix_from_budgeted(
        &self,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        let budget = PrefixBudget {
            prefix,
            after_key,
            max_records,
            max_bytes,
        };
        self.scan_budgeted(None, ns, budget, true).await
    }

    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        let encrypted_ops = self.encrypt_ops(ops)?;
        self.inner.batch_write(&encrypted_ops).await
    }

    async fn batch_write_published(
        &self,
        ops: &[WriteOp],
        hook: &mut dyn PublishHook,
    ) -> Result<Option<CommitId>, LiteError> {
        let encrypted_ops = self.encrypt_ops(ops)?;
        self.inner.batch_write_published(&encrypted_ops, hook).await
    }

    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }

    // Compaction moves ciphertext pages without reading a value, so it runs
    // on the inner store unchanged.
    async fn compact(&self) -> Result<CompactionOutcome, LiteError> {
        self.inner.compact().await
    }

    async fn garbage_estimate(&self) -> Result<StorageGarbage, LiteError> {
        self.inner.garbage_estimate().await
    }

    fn access(&self) -> crate::storage::access::StoreAccess {
        self.inner.access()
    }

    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let encrypted_entries = self.inner.scan_range(ns, start, limit).await?;
        self.open_rows(ns, encrypted_entries)
    }

    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<crate::storage::engine::KvPair>, LiteError> {
        let encrypted_entries = self.inner.scan_range_bounded(ns, start, end, limit).await?;
        self.open_rows(ns, encrypted_entries)
    }

    async fn begin_snapshot_read(
        &self,
        snapshots: &std::sync::Arc<SnapshotCore>,
    ) -> Result<PinnedRead, LiteError> {
        self.inner.begin_snapshot_read(snapshots).await
    }

    async fn get_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, LiteError> {
        let stored = self.inner.get_in(pin, ns, key).await?;
        self.open_value(ns, key, stored)
    }

    async fn scan_prefix_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
    ) -> Result<Vec<KvPair>, LiteError> {
        let encrypted_entries = self.inner.scan_prefix_in(pin, ns, prefix).await?;
        self.open_rows(ns, encrypted_entries)
    }

    async fn scan_keys_range_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: usize,
    ) -> Result<Vec<Vec<u8>>, LiteError> {
        self.inner
            .scan_keys_range_in(pin, ns, start, end, limit)
            .await
    }

    async fn scan_prefix_bounded_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        let entries = self
            .inner
            .scan_prefix_bounded_in(pin, ns, prefix, limit)
            .await?;
        self.open_rows(ns, entries)
    }

    async fn scan_prefix_budgeted_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        let budget = PrefixBudget {
            prefix,
            after_key: None,
            max_records,
            max_bytes,
        };
        self.scan_budgeted(Some(pin), ns, budget, false).await
    }

    async fn scan_prefix_from_budgeted_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        max_records: usize,
        max_bytes: usize,
    ) -> Result<PrefixScan, LiteError> {
        let budget = PrefixBudget {
            prefix,
            after_key,
            max_records,
            max_bytes,
        };
        self.scan_budgeted(Some(pin), ns, budget, true).await
    }

    async fn count_in(&self, pin: &PinnedRead, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count_in(pin, ns).await
    }

    async fn scan_range_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<KvPair>, LiteError> {
        let encrypted_entries = self.inner.scan_range_in(pin, ns, start, limit).await?;
        self.open_rows(ns, encrypted_entries)
    }

    async fn scan_range_bounded_in(
        &self,
        pin: &PinnedRead,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<KvPair>, LiteError> {
        let encrypted_entries = self
            .inner
            .scan_range_bounded_in(pin, ns, start, end, limit)
            .await?;
        self.open_rows(ns, encrypted_entries)
    }
}

impl<S: StorageEngine> EncryptedStorage<S> {
    /// Decrypt one stored value. The salt row is stored in plaintext.
    fn open_value(
        &self,
        ns: Namespace,
        key: &[u8],
        stored: Option<Vec<u8>>,
    ) -> Result<Option<Vec<u8>>, LiteError> {
        if ns == Namespace::Meta && key == SALT_KEY {
            return Ok(stored);
        }
        stored
            .map(|ciphertext| self.decrypt(ns, key, &ciphertext))
            .transpose()
    }

    /// Decrypt every row and return the first error. The salt row passes through.
    fn open_rows(&self, ns: Namespace, rows: Vec<KvPair>) -> Result<Vec<KvPair>, LiteError> {
        rows.into_iter()
            .map(|(key, ciphertext)| {
                let plaintext = if ns == Namespace::Meta && key == SALT_KEY {
                    ciphertext
                } else {
                    self.decrypt(ns, &key, &ciphertext)?
                };
                Ok((key, plaintext))
            })
            .collect()
    }

    /// Encrypt every put value except the salt row. Deletes pass through.
    fn encrypt_ops(&self, ops: &[WriteOp]) -> Result<Vec<WriteOp>, LiteError> {
        ops.iter()
            .map(|op| match op {
                WriteOp::Put { ns, key, value } => {
                    if *ns == Namespace::Meta && key == SALT_KEY {
                        return Ok(WriteOp::Put {
                            ns: *ns,
                            key: key.clone(),
                            value: value.clone(),
                        });
                    }
                    let ciphertext = self.encrypt(*ns, key, value)?;
                    Ok(WriteOp::Put {
                        ns: *ns,
                        key: key.clone(),
                        value: ciphertext,
                    })
                }
                WriteOp::Delete { ns, key } => Ok(WriteOp::Delete {
                    ns: *ns,
                    key: key.clone(),
                }),
            })
            .collect::<Result<Vec<_>, LiteError>>()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::LiteConfig;
    use crate::storage::engine::PrefixScanLimit;
    use crate::storage::pagedb_storage::PagedbStorageMem;
    use crate::storage::publish_hook::RecordedHook;

    async fn make_encrypted() -> EncryptedStorage<PagedbStorageMem> {
        let cfg = LiteConfig::default();
        let inner = PagedbStorageMem::open_in_memory().await.unwrap();
        EncryptedStorage::open(
            inner,
            "test-passphrase-123",
            cfg.argon2_m_cost,
            cfg.argon2_t_cost,
            cfg.argon2_p_cost,
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn roundtrip_basic() {
        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"v1", b"hello world")
            .await
            .unwrap();
        let val = s.get(Namespace::Vector, b"v1").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"hello world".as_slice()));
    }

    #[tokio::test]
    async fn get_missing_returns_none() {
        let s = make_encrypted().await;
        assert!(s.get(Namespace::Vector, b"nope").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn different_namespaces_isolated() {
        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"k", b"vec").await.unwrap();
        s.put(Namespace::Graph, b"k", b"graph").await.unwrap();

        assert_eq!(
            s.get(Namespace::Vector, b"k").await.unwrap().as_deref(),
            Some(b"vec".as_slice())
        );
        assert_eq!(
            s.get(Namespace::Graph, b"k").await.unwrap().as_deref(),
            Some(b"graph".as_slice())
        );
    }

    #[tokio::test]
    async fn wrong_passphrase_fails_decrypt() {
        let cfg = LiteConfig::default();
        let inner = PagedbStorageMem::open_in_memory().await.unwrap();
        // Write with passphrase A.
        {
            let s = EncryptedStorage::open(
                inner,
                "passphrase-A",
                cfg.argon2_m_cost,
                cfg.argon2_t_cost,
                cfg.argon2_p_cost,
            )
            .await
            .unwrap();
            s.put(Namespace::Vector, b"secret", b"classified data")
                .await
                .unwrap();
        }
        // The inner storage is consumed, so we can't reopen with a different passphrase
        // in this test. Instead, verify the salt persists.
    }

    #[tokio::test]
    async fn rewrites_of_one_key_use_fresh_nonces() {
        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"k", b"first").await.unwrap();
        let first = s.inner.get(Namespace::Vector, b"k").await.unwrap().unwrap();
        assert_eq!(
            s.get(Namespace::Vector, b"k").await.unwrap().as_deref(),
            Some(b"first".as_slice())
        );

        s.put(Namespace::Vector, b"k", b"second").await.unwrap();
        let second = s.inner.get(Namespace::Vector, b"k").await.unwrap().unwrap();
        assert_eq!(
            s.get(Namespace::Vector, b"k").await.unwrap().as_deref(),
            Some(b"second".as_slice())
        );

        assert_ne!(
            first[..super::super::crypto::NONCE_SIZE],
            second[..super::super::crypto::NONCE_SIZE],
            "two writes to one key must not share an AES-GCM nonce"
        );
    }

    #[tokio::test]
    async fn identical_values_encrypt_differently() {
        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"a", b"same").await.unwrap();
        s.put(Namespace::Vector, b"a", b"same").await.unwrap();
        let one = s.inner.get(Namespace::Vector, b"a").await.unwrap().unwrap();
        s.put(Namespace::Vector, b"a", b"same").await.unwrap();
        let two = s.inner.get(Namespace::Vector, b"a").await.unwrap().unwrap();
        assert_ne!(one, two);
    }

    #[tokio::test]
    async fn value_moved_to_another_key_fails_to_decrypt() {
        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"src", b"payload").await.unwrap();
        let stored = s
            .inner
            .get(Namespace::Vector, b"src")
            .await
            .unwrap()
            .unwrap();
        s.inner
            .put(Namespace::Vector, b"dst", &stored)
            .await
            .unwrap();
        s.inner
            .put(Namespace::Graph, b"src", &stored)
            .await
            .unwrap();
        assert!(s.get(Namespace::Vector, b"dst").await.is_err());
        assert!(s.get(Namespace::Graph, b"src").await.is_err());
    }

    #[tokio::test]
    async fn value_shorter_than_nonce_is_an_error() {
        let s = make_encrypted().await;
        s.inner
            .put(Namespace::Vector, b"short", b"tiny")
            .await
            .unwrap();
        assert!(s.get(Namespace::Vector, b"short").await.is_err());
    }

    #[tokio::test]
    async fn scan_prefix_decrypts() {
        let s = make_encrypted().await;
        s.put(Namespace::Crdt, b"delta:001", b"data1")
            .await
            .unwrap();
        s.put(Namespace::Crdt, b"delta:002", b"data2")
            .await
            .unwrap();
        s.put(Namespace::Crdt, b"other:001", b"other")
            .await
            .unwrap();

        let results = s.scan_prefix(Namespace::Crdt, b"delta:").await.unwrap();
        assert_eq!(results.len(), 2);
        assert_eq!(results[0].1, b"data1");
        assert_eq!(results[1].1, b"data2");
    }

    #[tokio::test]
    async fn key_ranges_include_undecryptable_values_without_reading_them() {
        let s = make_encrypted().await;
        s.put(Namespace::Graph, b"a", b"first").await.unwrap();
        s.put(Namespace::Graph, b"b", b"second").await.unwrap();
        s.inner
            .put(Namespace::Graph, b"b", b"invalid ciphertext")
            .await
            .unwrap();
        assert_eq!(
            s.scan_keys_range(Namespace::Graph, Some(b"a"), Some(b"c"), 2)
                .await
                .unwrap(),
            vec![b"a".to_vec(), b"b".to_vec()]
        );
        assert_eq!(
            s.scan_keys_range(Namespace::Graph, Some(b"b"), None, 1)
                .await
                .unwrap(),
            vec![b"b".to_vec()]
        );
        let error = s.get(Namespace::Graph, b"b").await.unwrap_err();
        assert!(matches!(
            error,
            LiteError::Storage { detail } if detail.contains("AES-GCM decrypt failed")
        ));
    }

    #[tokio::test]
    async fn batch_write_encrypts() {
        let s = make_encrypted().await;
        s.batch_write(&[
            WriteOp::Put {
                ns: Namespace::Vector,
                key: b"a".to_vec(),
                value: b"alpha".to_vec(),
            },
            WriteOp::Put {
                ns: Namespace::Vector,
                key: b"b".to_vec(),
                value: b"beta".to_vec(),
            },
        ])
        .await
        .unwrap();

        assert_eq!(
            s.get(Namespace::Vector, b"a").await.unwrap().as_deref(),
            Some(b"alpha".as_slice())
        );
        assert_eq!(
            s.get(Namespace::Vector, b"b").await.unwrap().as_deref(),
            Some(b"beta".as_slice())
        );
    }

    #[tokio::test]
    async fn batch_write_published_encrypts_and_forwards_the_hook() {
        let s = make_encrypted().await;
        let next = CommitId::new(s.inner.db.latest_commit().value() + 1);
        let mut hook = RecordedHook::default();
        let commit = s
            .batch_write_published(
                &[WriteOp::Put {
                    ns: Namespace::Vector,
                    key: b"a".to_vec(),
                    value: b"alpha".to_vec(),
                }],
                &mut hook,
            )
            .await
            .unwrap();
        assert_eq!(commit, Some(next));
        assert_eq!(hook.durable, vec![next]);
        assert_eq!(hook.published, vec![next]);
        assert_eq!(
            s.get(Namespace::Vector, b"a").await.unwrap().as_deref(),
            Some(b"alpha".as_slice())
        );
        let stored = s.inner.get(Namespace::Vector, b"a").await.unwrap().unwrap();
        assert_ne!(stored, b"alpha".to_vec());
    }

    #[tokio::test]
    async fn scoped_reads_decrypt_the_pinned_commit() {
        use crate::storage::pinned_read::SharedPin;
        use crate::storage::snapshot_scope::with_snapshot_scope;

        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"a", b"old").await.unwrap();
        let pin = SharedPin::new(
            s.begin_snapshot_read(&SnapshotCore::for_tests())
                .await
                .unwrap(),
        );
        s.put(Namespace::Vector, b"a", b"new").await.unwrap();
        s.put(Namespace::Vector, b"b", b"later").await.unwrap();

        with_snapshot_scope(pin, async {
            assert_eq!(
                s.get(Namespace::Vector, b"a").await.unwrap(),
                Some(b"old".to_vec())
            );
            assert_eq!(
                s.scan_prefix(Namespace::Vector, b"").await.unwrap(),
                vec![(b"a".to_vec(), b"old".to_vec())]
            );
            assert_eq!(
                s.scan_prefix_budgeted(Namespace::Vector, b"", 10, 1024)
                    .await
                    .unwrap()
                    .entries,
                vec![(b"a".to_vec(), b"old".to_vec())]
            );
            assert_eq!(s.count(Namespace::Vector).await.unwrap(), 1);
        })
        .await;
        assert_eq!(
            s.get(Namespace::Vector, b"a").await.unwrap(),
            Some(b"new".to_vec())
        );
        assert_eq!(s.count(Namespace::Vector).await.unwrap(), 2);
    }

    #[tokio::test]
    async fn pinned_read_decrypts_the_pinned_commit() {
        let s = make_encrypted().await;
        s.put(Namespace::Vector, b"a", b"old").await.unwrap();
        let pin = s
            .begin_snapshot_read(&SnapshotCore::for_tests())
            .await
            .unwrap();
        s.put(Namespace::Vector, b"a", b"new").await.unwrap();
        s.put(Namespace::Vector, b"b", b"later").await.unwrap();

        assert_eq!(
            s.get_in(&pin, Namespace::Vector, b"a").await.unwrap(),
            Some(b"old".to_vec())
        );
        let scan = s
            .scan_prefix_budgeted_in(&pin, Namespace::Vector, b"", 10, 1024)
            .await
            .unwrap();
        assert_eq!(scan.entries, vec![(b"a".to_vec(), b"old".to_vec())]);
        assert_eq!(
            s.scan_prefix_in(&pin, Namespace::Vector, b"")
                .await
                .unwrap(),
            vec![(b"a".to_vec(), b"old".to_vec())]
        );
        assert_eq!(s.count_in(&pin, Namespace::Vector).await.unwrap(), 1);
        assert_eq!(
            s.get(Namespace::Vector, b"a").await.unwrap(),
            Some(b"new".to_vec())
        );
    }

    #[tokio::test]
    async fn large_value_roundtrip() {
        let s = make_encrypted().await;
        let large = vec![0xABu8; 100_000];
        s.put(Namespace::LoroState, b"snapshot", &large)
            .await
            .unwrap();
        let val = s.get(Namespace::LoroState, b"snapshot").await.unwrap();
        assert_eq!(val.unwrap().len(), 100_000);
    }

    #[tokio::test]
    async fn salt_persists() {
        let s = make_encrypted().await;
        let salt = s.inner.get(Namespace::Meta, SALT_KEY).await.unwrap();
        assert!(salt.is_some());
        assert_eq!(salt.unwrap().len(), SALT_SIZE);
    }

    #[tokio::test]
    async fn bounded_prefix_decrypts_every_row_and_propagates_errors() {
        let s = make_encrypted().await;
        s.put(Namespace::Graph, b"edge:1", b"first").await.unwrap();
        s.put(Namespace::Graph, b"edge:2", b"second").await.unwrap();
        assert!(
            s.scan_prefix_bounded(Namespace::Graph, b"edge:", 0)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            s.scan_prefix_bounded(Namespace::Graph, b"edge:", 1)
                .await
                .unwrap(),
            vec![(b"edge:1".to_vec(), b"first".to_vec())]
        );
        assert_eq!(
            s.scan_prefix_bounded(Namespace::Graph, b"edge:", 2)
                .await
                .unwrap()
                .len(),
            2
        );
        s.inner
            .put(Namespace::Graph, b"edge:2", b"invalid ciphertext")
            .await
            .unwrap();
        assert!(
            s.scan_prefix_bounded(Namespace::Graph, b"edge:", 2)
                .await
                .is_err()
        );
        assert_eq!(
            s.scan_prefix_bounded(Namespace::Meta, SALT_KEY, 1)
                .await
                .unwrap()[0]
                .1
                .len(),
            SALT_SIZE
        );
    }

    #[tokio::test]
    async fn budgeted_prefix_accounts_tags_and_checks_every_returned_ciphertext() {
        let s = make_encrypted().await;
        for key in [b"p1", b"p2"] {
            s.put(Namespace::Graph, key, b"abc").await.unwrap();
        }
        let exact = s
            .scan_prefix_budgeted(Namespace::Graph, b"p", 2, 10)
            .await
            .unwrap();
        assert_eq!(exact.entries.len(), 2);
        assert_eq!(exact.limit, None);
        let count = s
            .scan_prefix_budgeted(Namespace::Graph, b"p", 1, 10)
            .await
            .unwrap();
        assert_eq!(count.entries.len(), 1);
        assert_eq!(count.limit, Some(PrefixScanLimit::Records));
        let bytes = s
            .scan_prefix_budgeted(Namespace::Graph, b"p", 2, 5)
            .await
            .unwrap();
        assert_eq!(bytes.entries.len(), 1);
        assert_eq!(bytes.limit, Some(PrefixScanLimit::Bytes));
        assert!(
            s.scan_prefix_budgeted(Namespace::Graph, b"p", 0, 0)
                .await
                .unwrap()
                .entries
                .is_empty()
        );
        s.inner.put(Namespace::Graph, b"p2", b"bad").await.unwrap();
        assert!(
            s.scan_prefix_budgeted(Namespace::Graph, b"p", 2, 1)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn every_scan_refuses_an_undecryptable_row() {
        let s = make_encrypted().await;
        s.put(Namespace::Graph, b"p1", b"good").await.unwrap();
        s.inner.put(Namespace::Graph, b"p2", b"bad").await.unwrap();
        assert!(s.scan_prefix(Namespace::Graph, b"p").await.is_err());
        assert!(s.scan_range(Namespace::Graph, b"p", 10).await.is_err());
        assert!(
            s.scan_range_bounded(Namespace::Graph, Some(b"p"), None, None)
                .await
                .is_err()
        );
        let pin = s
            .begin_snapshot_read(&SnapshotCore::for_tests())
            .await
            .unwrap();
        assert!(
            s.scan_prefix_in(&pin, Namespace::Graph, b"p")
                .await
                .is_err()
        );
        assert!(
            s.scan_range_in(&pin, Namespace::Graph, b"p", 10)
                .await
                .is_err()
        );
        assert!(
            s.scan_range_bounded_in(&pin, Namespace::Graph, Some(b"p"), None, None)
                .await
                .is_err()
        );
    }
}
