// SPDX-License-Identifier: Apache-2.0

//! Namespaced rows, ordered batches, and compaction.

use std::collections::HashSet;

use bytes::Bytes;
use nodedb_types::Namespace;
use pagedb::vfs::Vfs;
use pagedb::{CommitPublication, ReadTxn};

use super::reader::ReadSlot;
use crate::error::LiteError;
use crate::storage::engine::{CompactionOutcome, StorageGarbage, WriteOp};
use crate::storage::pagedb_storage::keys::{KeyBuf, prefix_key};
use crate::storage::pagedb_storage::types::PagedbStorage;
use crate::storage::publish_hook::{CommitId, PublishHook};

impl<V: Vfs + Clone + 'static> PagedbStorage<V> {
    pub(super) async fn get_rows(
        &self,
        ns: Namespace,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        get_in_txn(txn, ns, key).await
    }
}

impl<V: Vfs + Clone> PagedbStorage<V> {
    pub(super) async fn put_rows(
        &self,
        ns: Namespace,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), LiteError> {
        let res = async {
            let composite = prefix_key(ns, key);
            let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
            txn.put(&composite, value).await.map_err(LiteError::from)?;
            txn.commit().await.map(|_| ()).map_err(LiteError::from)
        }
        .await;
        self.record_write_result(res)
    }

    pub(super) async fn delete_rows(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        let res = async {
            let composite = prefix_key(ns, key);
            let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
            txn.delete(&composite).await.map_err(LiteError::from)?;
            txn.commit().await.map(|_| ()).map_err(LiteError::from)
        }
        .await;
        self.record_write_result(res)
    }

    pub(super) async fn batch_write_rows(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        if ops.is_empty() {
            return Ok(());
        }
        let res = async {
            let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
            apply_write_ops(&mut txn, ops).await?;
            txn.commit().await.map(|_| ()).map_err(LiteError::from)
        }
        .await;
        self.record_write_result(res)
    }

    /// Commit `ops` with `hook` running at pagedb's publication points.
    ///
    /// An empty `ops` still commits a new commit id, so `hook` runs under the reader gate.
    pub(super) async fn batch_write_published_rows(
        &self,
        ops: &[WriteOp],
        hook: &mut dyn PublishHook,
    ) -> Result<Option<CommitId>, LiteError> {
        let res = async {
            let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
            apply_write_ops(&mut txn, ops).await?;
            let mut bridge = Bridge(hook);
            let commit = txn
                .commit_with(&mut bridge)
                .await
                .map_err(LiteError::from)?;
            Ok(Some(commit))
        }
        .await;
        self.record_write_result(res)
    }

    pub(super) async fn compact_rows(&self) -> Result<CompactionOutcome, LiteError> {
        let stats = self.db.compact_now().await.map_err(LiteError::from)?;
        // `compact_now` repacks and truncates; it does not touch retired segment files. Reclaiming those is `gc_now`, which picks up the retirements that a reader pin deferred past their commit.
        let gc = self.db.gc_now().await.map_err(LiteError::from)?;
        Ok(CompactionOutcome {
            reclaimed_pages: stats.main_db_pages_reclaimed,
            segments_repacked: stats.segments_repacked,
            file_bytes_freed: stats.bytes_truncated,
            reclaimed_segments: gc.reclaimed_segments,
            segment_bytes_freed: gc.reclaimed_bytes,
            vector_nodes_removed: 0,
            declined_readers_pinned: stats.declined_readers_pinned,
        })
    }

    /// Free-list entries against the allocation high-water mark.
    ///
    /// Each free-list entry names one page. `stats` registers no reader, so
    /// the read never makes a concurrent compaction decline.
    pub(super) async fn garbage_rows(&self) -> Result<StorageGarbage, LiteError> {
        let stats = self.db.stats().await.map_err(LiteError::from)?;
        Ok(StorageGarbage {
            free_pages: stats.free_list_pending_entries,
            allocated_pages: stats.main_db_next_page_id,
            retained_bytes: stats.free_list_pending_entries.saturating_mul(4096),
        })
    }
}

/// Read one namespaced row through `txn`.
pub(super) async fn get_in_txn<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    ns: Namespace,
    key: &[u8],
) -> Result<Option<Vec<u8>>, LiteError> {
    let composite = KeyBuf::new(ns, key);
    // pagedb hands back a `Bytes` sharing the cached page; `StorageEngine` is defined in owned `Vec<u8>`, so the borrow ends at this boundary.
    txn.get(composite.as_slice())
        .await
        .map(|opt| opt.map(|v| v.to_vec()))
        .map_err(LiteError::from)
}

/// Forwards pagedb's publication points to a Lite [`PublishHook`].
struct Bridge<'a>(&'a mut dyn PublishHook);

impl CommitPublication for Bridge<'_> {
    fn after_durable(&mut self, commit: CommitId) {
        self.0.after_durable(commit);
    }

    fn at_publish(&mut self, commit: CommitId) {
        crate::storage::publish_hook::publish_at(&mut *self.0, commit);
    }
}

/// Apply ordered logical writes inside an existing pagedb transaction.
pub(crate) async fn apply_write_ops<V: Vfs + Clone>(
    txn: &mut pagedb::WriteTxn<'_, V>,
    ops: &[WriteOp],
) -> Result<(), LiteError> {
    // Duplicate keys require ordered writes to preserve last-write semantics.
    let all_keys: Vec<Vec<u8>> = ops
        .iter()
        .map(|op| match op {
            WriteOp::Put { ns, key, .. } => prefix_key(*ns, key),
            WriteOp::Delete { ns, key } => prefix_key(*ns, key),
        })
        .collect();
    let unique_count = all_keys.iter().collect::<HashSet<_>>().len();

    if unique_count < all_keys.len() {
        for (op, composite) in ops.iter().zip(all_keys) {
            match op {
                WriteOp::Put { value, .. } => {
                    txn.put(&composite, value).await.map_err(LiteError::from)?;
                }
                WriteOp::Delete { .. } => {
                    txn.delete(&composite).await.map_err(LiteError::from)?;
                }
            }
        }
    } else {
        // Unique keys use sorted batch APIs within this transaction. Bytes avoids extra B-tree buffer copies.
        let mut puts: Vec<(Bytes, Bytes)> = Vec::new();
        let mut deletes: Vec<Vec<u8>> = Vec::new();

        for (op, composite) in ops.iter().zip(all_keys) {
            match op {
                WriteOp::Put { value, .. } => {
                    puts.push((Bytes::from(composite), Bytes::from(value.clone())));
                }
                WriteOp::Delete { .. } => {
                    deletes.push(composite);
                }
            }
        }

        puts.sort_unstable_by(|(a, _), (b, _)| a.cmp(b));
        deletes.sort_unstable();

        if !puts.is_empty() {
            txn.put_batch(puts).await.map_err(LiteError::from)?;
        }
        if !deletes.is_empty() {
            txn.delete_batch(deletes).await.map_err(LiteError::from)?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use pagedb::vfs::memory::MemVfs;

    use nodedb_types::Namespace;

    use crate::storage::engine::{StorageEngine, WriteOp};
    use crate::storage::pagedb_storage::types::PagedbStorage;
    use crate::storage::publish_hook::{CommitId, RecordedHook};

    async fn make_storage() -> PagedbStorage<MemVfs> {
        PagedbStorage::open_in_memory().await.unwrap()
    }

    #[tokio::test]
    async fn put_get_roundtrip() {
        let s = make_storage().await;
        s.put(Namespace::Vector, b"v1", b"hello").await.unwrap();
        let val = s.get(Namespace::Vector, b"v1").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"hello".as_slice()));
    }

    #[tokio::test]
    async fn get_missing_returns_none() {
        let s = make_storage().await;
        let val = s.get(Namespace::Vector, b"nope").await.unwrap();
        assert!(val.is_none());
    }

    #[tokio::test]
    async fn put_overwrites() {
        let s = make_storage().await;
        s.put(Namespace::Graph, b"k", b"first").await.unwrap();
        s.put(Namespace::Graph, b"k", b"second").await.unwrap();
        let val = s.get(Namespace::Graph, b"k").await.unwrap();
        assert_eq!(val.as_deref(), Some(b"second".as_slice()));
    }

    #[tokio::test]
    async fn delete_removes_key() {
        let s = make_storage().await;
        s.put(Namespace::Crdt, b"k", b"val").await.unwrap();
        s.delete(Namespace::Crdt, b"k").await.unwrap();
        assert!(s.get(Namespace::Crdt, b"k").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn delete_nonexistent_is_noop() {
        let s = make_storage().await;
        s.delete(Namespace::Meta, b"ghost").await.unwrap();
    }

    #[tokio::test]
    async fn namespaces_are_isolated() {
        let s = make_storage().await;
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
    async fn batch_write_atomic() {
        let s = make_storage().await;
        s.put(Namespace::Crdt, b"to_delete", b"old").await.unwrap();

        s.batch_write(&[
            WriteOp::Put {
                ns: Namespace::Crdt,
                key: b"new1".to_vec(),
                value: b"val1".to_vec(),
            },
            WriteOp::Put {
                ns: Namespace::Crdt,
                key: b"new2".to_vec(),
                value: b"val2".to_vec(),
            },
            WriteOp::Delete {
                ns: Namespace::Crdt,
                key: b"to_delete".to_vec(),
            },
        ])
        .await
        .unwrap();

        assert!(s.get(Namespace::Crdt, b"new1").await.unwrap().is_some());
        assert!(s.get(Namespace::Crdt, b"new2").await.unwrap().is_some());
        assert!(
            s.get(Namespace::Crdt, b"to_delete")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn completed_batches_precede_fresh_receipt_and_payload_reads() {
        let storage = make_storage().await;
        for ordinal in 0u64..4 {
            let expected = ordinal.to_be_bytes().to_vec();
            storage
                .batch_write(&[
                    WriteOp::Put {
                        ns: Namespace::Meta,
                        key: b"receipt".to_vec(),
                        value: expected.clone(),
                    },
                    WriteOp::Put {
                        ns: Namespace::LoroState,
                        key: b"payload".to_vec(),
                        value: expected.clone(),
                    },
                ])
                .await
                .unwrap();
            assert_eq!(
                storage.get(Namespace::Meta, b"receipt").await.unwrap(),
                Some(expected.clone())
            );
            assert_eq!(
                storage.get(Namespace::LoroState, b"payload").await.unwrap(),
                Some(expected)
            );
        }
    }

    /// Same-key put-then-delete in a batch: the delete must win.
    #[tokio::test]
    async fn batch_write_same_key_put_then_delete() {
        let s = make_storage().await;
        s.batch_write(&[
            WriteOp::Put {
                ns: Namespace::Meta,
                key: b"clash".to_vec(),
                value: b"written".to_vec(),
            },
            WriteOp::Delete {
                ns: Namespace::Meta,
                key: b"clash".to_vec(),
            },
        ])
        .await
        .unwrap();
        // Delete came after Put in the ops slice, so the key must be absent.
        assert!(s.get(Namespace::Meta, b"clash").await.unwrap().is_none());
    }

    /// Same-key delete-then-put in a batch: the put must win.
    #[tokio::test]
    async fn batch_write_same_key_delete_then_put() {
        let s = make_storage().await;
        s.put(Namespace::Meta, b"exists", b"old").await.unwrap();
        s.batch_write(&[
            WriteOp::Delete {
                ns: Namespace::Meta,
                key: b"exists".to_vec(),
            },
            WriteOp::Put {
                ns: Namespace::Meta,
                key: b"exists".to_vec(),
                value: b"new".to_vec(),
            },
        ])
        .await
        .unwrap();
        // Put came after Delete, so the key must be present with the new value.
        assert_eq!(
            s.get(Namespace::Meta, b"exists").await.unwrap().as_deref(),
            Some(b"new".as_slice())
        );
    }

    #[tokio::test]
    async fn batch_write_empty_is_noop() {
        let s = make_storage().await;
        s.batch_write(&[]).await.unwrap();
    }

    #[tokio::test]
    async fn count_entries() {
        let s = make_storage().await;
        assert_eq!(s.count(Namespace::Vector).await.unwrap(), 0);

        s.put(Namespace::Vector, b"v1", b"a").await.unwrap();
        s.put(Namespace::Vector, b"v2", b"b").await.unwrap();
        s.put(Namespace::Graph, b"g1", b"c").await.unwrap();

        assert_eq!(s.count(Namespace::Vector).await.unwrap(), 2);
        assert_eq!(s.count(Namespace::Graph).await.unwrap(), 1);
        assert_eq!(s.count(Namespace::Crdt).await.unwrap(), 0);
    }

    #[tokio::test]
    async fn large_value_roundtrip() {
        let s = make_storage().await;
        let large = vec![0xABu8; 1_000_000];
        s.put(Namespace::Vector, b"hnsw:layer0", &large)
            .await
            .unwrap();
        let val = s.get(Namespace::Vector, b"hnsw:layer0").await.unwrap();
        assert_eq!(val.unwrap().len(), 1_000_000);
    }

    /// In-memory engine: `compact()` is a successful no-op (nothing to reclaim).
    #[tokio::test]
    async fn compact_mem_is_ok_noop() {
        let s = make_storage().await;
        s.put(Namespace::Vector, b"v1", b"hello").await.unwrap();
        s.put(Namespace::Graph, b"g1", b"world").await.unwrap();
        let outcome = s.compact().await.unwrap();
        // Data still readable after compaction.
        assert_eq!(
            s.get(Namespace::Vector, b"v1").await.unwrap().as_deref(),
            Some(b"hello".as_slice())
        );
        // MemVfs has no file truncation, but the call must succeed regardless.
        let _ = outcome.reclaimed_pages;
    }

    /// Disk-backed engine on a tempdir: write rows (including churn that leaves dead pages), then `compact()` must succeed and report a non-negative outcome. Data must remain intact afterward.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn compact_default_disk_is_ok() {
        use pagedb::vfs::DefaultVfs;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("compact-test.db");
        let s = PagedbStorage::<DefaultVfs>::open(
            &path,
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap();

        // Churn: write then overwrite/delete a batch of keys so the deferred-free list has pages to reclaim.
        for i in 0u32..200 {
            let key = i.to_be_bytes();
            s.put(Namespace::Meta, &key, &vec![0xCDu8; 512])
                .await
                .unwrap();
        }
        for i in 0u32..150 {
            let key = i.to_be_bytes();
            s.delete(Namespace::Meta, &key).await.unwrap();
        }

        let outcome = s.compact().await.unwrap();

        // Surviving keys still readable.
        let survivor = 175u32.to_be_bytes();
        assert!(s.get(Namespace::Meta, &survivor).await.unwrap().is_some());

        // Outcome fields are well-formed (u64/u32 — always >= 0); just touch them so the assertion documents the reported shape.
        let _ = (
            outcome.reclaimed_pages,
            outcome.segments_repacked,
            outcome.file_bytes_freed,
        );
    }

    /// Deleting most rows leaves their pages on the free list. The estimate
    /// counts them against the high-water mark, and a compaction empties it.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn garbage_estimate_counts_freed_pages() {
        use pagedb::vfs::DefaultVfs;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("garbage-estimate.db");
        let s = PagedbStorage::<DefaultVfs>::open(
            &path,
            crate::storage::encryption::Encryption::Plaintext,
        )
        .await
        .unwrap();

        let fill: Vec<WriteOp> = (0u32..2_000)
            .map(|i| WriteOp::Put {
                ns: Namespace::Meta,
                key: i.to_be_bytes().to_vec(),
                value: vec![0xCDu8; 1_024],
            })
            .collect();
        s.batch_write(&fill).await.unwrap();
        let filled = s.garbage_estimate().await.unwrap();
        assert!(filled.allocated_pages > 0, "{filled:?}");

        let deletes: Vec<WriteOp> = (0u32..1_900)
            .map(|i| WriteOp::Delete {
                ns: Namespace::Meta,
                key: i.to_be_bytes().to_vec(),
            })
            .collect();
        s.batch_write(&deletes).await.unwrap();
        let churned = s.garbage_estimate().await.unwrap();
        assert!(churned.warrants_auto_compaction(), "{churned:?}");

        s.compact().await.unwrap();
        let compacted = s.garbage_estimate().await.unwrap();
        assert!(!compacted.warrants_auto_compaction(), "{compacted:?}");
        assert!(
            s.get(Namespace::Meta, &1_950u32.to_be_bytes())
                .await
                .unwrap()
                .is_some()
        );
    }

    fn row(value: u64) -> WriteOp {
        WriteOp::Put {
            ns: Namespace::Meta,
            key: b"round".to_vec(),
            value: value.to_le_bytes().to_vec(),
        }
    }

    #[tokio::test]
    async fn published_batch_runs_each_hook_once_with_the_commit_id() {
        let s = make_storage().await;
        let next = CommitId::new(s.db.latest_commit().value() + 1);
        let mut hook = RecordedHook::default();
        let commit = s.batch_write_published(&[row(1)], &mut hook).await.unwrap();
        assert_eq!(commit, Some(next));
        assert_eq!(hook.durable, vec![next]);
        assert_eq!(hook.published, vec![next]);
        assert_eq!(s.db.latest_commit(), next);
        assert_eq!(
            s.get(Namespace::Meta, b"round").await.unwrap(),
            Some(1u64.to_le_bytes().to_vec())
        );
    }

    #[tokio::test]
    async fn empty_published_batch_commits_and_runs_the_hook() {
        let s = make_storage().await;
        let next = CommitId::new(s.db.latest_commit().value() + 1);
        let mut hook = RecordedHook::default();
        let commit = s.batch_write_published(&[], &mut hook).await.unwrap();
        assert_eq!(commit, Some(next));
        assert_eq!(hook.published, vec![next]);
        assert_eq!(s.db.latest_commit(), next);
    }

    /// A read-only observer refuses the write transaction, so no header is written.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn write_refused_before_the_header_runs_no_hook() {
        use crate::error::LiteError;
        use crate::storage::encryption::Encryption;
        use pagedb::vfs::DefaultVfs;

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("refused.db");
        let writer = PagedbStorage::<DefaultVfs>::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        writer.batch_write(&[row(1)]).await.unwrap();
        let observer = PagedbStorage::<DefaultVfs>::open_read_only(&path, Encryption::Plaintext)
            .await
            .unwrap();
        let before = observer.db.latest_commit();
        let mut hook = RecordedHook::default();
        let result = observer.batch_write_published(&[row(2)], &mut hook).await;
        assert!(matches!(result, Err(LiteError::ReadOnly { .. })));
        assert!(hook.durable.is_empty());
        assert!(hook.published.is_empty());
        assert_eq!(observer.db.latest_commit(), before);
    }

    /// Every capture pins a commit whose `at_publish` has already run.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn racing_captures_never_see_a_commit_before_its_hook() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

        use crate::storage::publish_hook::PublishHook;

        /// Stores each published commit id in a shared clock.
        struct Clock {
            published: Arc<AtomicU64>,
            ran: bool,
        }

        impl PublishHook for Clock {
            fn at_publish(&mut self, commit: CommitId) {
                self.published.store(commit.value(), Ordering::SeqCst);
                self.ran = true;
            }

            fn ran(&self) -> bool {
                self.ran
            }
        }

        const COMMITS: u64 = 200;
        const READERS: usize = 2;
        let s = make_storage().await;
        let base = s.db.latest_commit();
        let published = Arc::new(AtomicU64::new(base.value()));
        let done = Arc::new(AtomicBool::new(false));

        let writer_storage = s.clone();
        let writer_published = Arc::clone(&published);
        let writer_done = Arc::clone(&done);
        let writer = tokio::spawn(async move {
            for round in 1..=COMMITS {
                let mut hook = Clock {
                    published: Arc::clone(&writer_published),
                    ran: false,
                };
                let commit = writer_storage
                    .batch_write_published(&[row(round)], &mut hook)
                    .await
                    .unwrap();
                assert!(hook.ran());
                assert_eq!(commit, Some(CommitId::new(base.value() + round)));
            }
            writer_done.store(true, Ordering::SeqCst);
        });

        let readers: Vec<_> = (0..READERS)
            .map(|_| {
                let db = Arc::clone(&s.db);
                let published = Arc::clone(&published);
                let done = Arc::clone(&done);
                tokio::spawn(async move {
                    let mut captures = 0u64;
                    while !done.load(Ordering::SeqCst) {
                        let clock = Arc::clone(&published);
                        let (read, (pinned, counter)) = db
                            .begin_read_owned_with(false, move |commit| {
                                (commit, clock.load(Ordering::SeqCst))
                            })
                            .await
                            .unwrap();
                        assert_eq!(read.commit_id(), pinned);
                        assert_eq!(
                            counter,
                            pinned.value(),
                            "a capture saw storage before its publication hook"
                        );
                        captures += 1;
                        tokio::task::yield_now().await;
                    }
                    captures
                })
            })
            .collect();

        writer.await.unwrap();
        for reader in readers {
            assert!(reader.await.unwrap() > 0);
        }
        assert_eq!(published.load(Ordering::SeqCst), base.value() + COMMITS);
    }
}
