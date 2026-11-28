// SPDX-License-Identifier: Apache-2.0

//! Readers pinned to one published commit.

use std::sync::Arc;

use pagedb::OwnedReadTxn;
use pagedb::vfs::Vfs;

use crate::error::LiteError;
use crate::storage::pagedb_storage::types::PagedbStorage;
use crate::storage::pinned_read::{PinnableTxn, PinnedRead, SnapshotCut};
use crate::storage::publish_hook::CommitId;

impl<V: Vfs + Clone + 'static> PagedbStorage<V> {
    /// This store's identity.
    ///
    /// A pinned read holds a share of the `Db`, so the address stays unique while the pin lives.
    pub(super) fn store_id(&self) -> usize {
        Arc::as_ptr(&self.db).cast::<()>() as usize
    }

    /// Pin a non-abortable reader at the latest published commit.
    ///
    /// `capture` runs inside pagedb reader admission, as `Db::begin_read_owned_with` describes.
    pub(super) async fn begin_snapshot_read_rows<F>(
        &self,
        capture: F,
    ) -> Result<PinnedRead, LiteError>
    where
        F: FnOnce(CommitId) -> SnapshotCut,
        OwnedReadTxn<V>: PinnableTxn,
    {
        let (txn, cut) = self
            .db
            .begin_read_owned_with(true, capture)
            .await
            .map_err(LiteError::from)?;
        if cut.commit != txn.commit_id() {
            return Err(LiteError::Storage {
                detail: format!(
                    "snapshot capture named commit {} for a reader pinned at commit {}: build the cut from the commit the capture receives",
                    cut.commit.value(),
                    txn.commit_id().value()
                ),
            });
        }
        Ok(PinnedRead::pinned(self.store_id(), txn, cut))
    }

    /// The reader `pin` holds on this store.
    pub(super) fn pinned_txn<'p>(
        &self,
        pin: &'p PinnedRead,
    ) -> Result<&'p OwnedReadTxn<V>, LiteError> {
        pin.txn::<OwnedReadTxn<V>>(self.store_id())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use nodedb_types::Namespace;
    use pagedb::vfs::memory::MemVfs;
    use pagedb::{Db, ReaderStallPolicy, RealmId};

    use crate::error::LiteError;
    use crate::storage::engine::{StorageEngine, WriteOp};
    use crate::storage::pagedb_storage::types::{PagedbStorage, lite_open_options};
    use crate::storage::pinned_read::SnapshotCut;
    use crate::storage::publish_hook::{CommitId, RecordedHook};

    async fn make_storage() -> PagedbStorage<MemVfs> {
        PagedbStorage::open_in_memory().await.unwrap()
    }

    fn put(key: &[u8], value: &[u8]) -> WriteOp {
        WriteOp::Put {
            ns: Namespace::Meta,
            key: key.to_vec(),
            value: value.to_vec(),
        }
    }

    fn delete(key: &[u8]) -> WriteOp {
        WriteOp::Delete {
            ns: Namespace::Meta,
            key: key.to_vec(),
        }
    }

    #[tokio::test]
    async fn pinned_read_keeps_its_commit_after_later_batches() {
        let s = make_storage().await;
        s.batch_write(&[put(b"k", b"v1"), put(b"d", b"gone")])
            .await
            .unwrap();
        let pin = s.begin_snapshot_read(SnapshotCut::at).await.unwrap();
        s.batch_write(&[put(b"k", b"v2"), put(b"k2", b"new"), delete(b"d")])
            .await
            .unwrap();

        let ns = Namespace::Meta;
        let old = vec![
            (b"d".to_vec(), b"gone".to_vec()),
            (b"k".to_vec(), b"v1".to_vec()),
        ];
        assert_eq!(
            s.get_in(&pin, ns, b"k").await.unwrap(),
            Some(b"v1".to_vec())
        );
        assert_eq!(
            s.get_in(&pin, ns, b"d").await.unwrap(),
            Some(b"gone".to_vec())
        );
        assert_eq!(s.get_in(&pin, ns, b"k2").await.unwrap(), None);
        assert_eq!(s.scan_prefix_in(&pin, ns, b"").await.unwrap(), old);
        assert_eq!(s.scan_range_in(&pin, ns, b"", 10).await.unwrap(), old);
        assert_eq!(
            s.scan_range_bounded_in(&pin, ns, None, None, None)
                .await
                .unwrap(),
            old
        );
        assert_eq!(
            s.scan_keys_range_in(&pin, ns, None, None, 10)
                .await
                .unwrap(),
            vec![b"d".to_vec(), b"k".to_vec()]
        );
        assert_eq!(
            s.scan_prefix_bounded_in(&pin, ns, b"", 10).await.unwrap(),
            old
        );
        assert_eq!(
            s.scan_prefix_budgeted_in(&pin, ns, b"", 10, 1024)
                .await
                .unwrap()
                .entries,
            old
        );
        assert_eq!(
            s.scan_prefix_from_budgeted_in(&pin, ns, b"", Some(b"d".as_slice()), 10, 1024)
                .await
                .unwrap()
                .entries,
            vec![(b"k".to_vec(), b"v1".to_vec())]
        );
        assert_eq!(s.count_in(&pin, ns).await.unwrap(), 2);

        assert_eq!(s.get(ns, b"k").await.unwrap(), Some(b"v2".to_vec()));
        assert_eq!(s.get(ns, b"d").await.unwrap(), None);
        assert_eq!(s.count(ns).await.unwrap(), 2);
        assert_eq!(s.get(ns, b"k2").await.unwrap(), Some(b"new".to_vec()));

        s.compact().await.unwrap();
        assert_eq!(
            s.get_in(&pin, ns, b"k").await.unwrap(),
            Some(b"v1".to_vec())
        );
    }

    #[tokio::test]
    async fn cut_commit_equals_the_pinned_txn_commit() {
        let s = make_storage().await;
        s.batch_write(&[put(b"k", b"v1")]).await.unwrap();
        let pin = s.begin_snapshot_read(SnapshotCut::at).await.unwrap();
        assert_eq!(pin.commit(), s.db.latest_commit());
        assert_eq!(pin.commit(), s.pinned_txn(&pin).unwrap().commit_id());
        assert!(pin.cut().captured_at_ms > 0);

        let mut hook = RecordedHook::default();
        let later = s
            .batch_write_published(&[put(b"k", b"v2")], &mut hook)
            .await
            .unwrap()
            .unwrap();
        assert!(later > pin.commit());
        assert_eq!(pin.cut().commit, s.pinned_txn(&pin).unwrap().commit_id());

        let mismatched = s
            .begin_snapshot_read(|_| SnapshotCut::at(CommitId::new(0)))
            .await;
        assert!(matches!(mismatched, Err(LiteError::Storage { .. })));
    }

    /// Overwrite every key `rounds` times, so each commit defers the pages it replaces.
    async fn churn(s: &PagedbStorage<MemVfs>, rounds: u32) -> Result<(), LiteError> {
        for round in 0..rounds {
            let ops: Vec<WriteOp> = (0u32..100)
                .map(|key| put(&key.to_be_bytes(), &[round as u8; 512]))
                .collect();
            s.batch_write(&ops).await?;
        }
        Ok(())
    }

    async fn tight_store() -> PagedbStorage<MemVfs> {
        let options = lite_open_options(false).with_reader_stall_threshold_pages(1);
        let db = Db::open(MemVfs::new(), [0; 32], 4096, RealmId::new([0; 16]), options)
            .await
            .unwrap();
        PagedbStorage::from_db(
            db,
            #[cfg(not(target_arch = "wasm32"))]
            None,
        )
    }

    #[tokio::test]
    async fn pinned_read_never_blocks_or_fails_a_writer() {
        let s = tight_store().await;
        assert_eq!(s.db.reader_stall_policy(), ReaderStallPolicy::Unbounded);
        churn(&s, 1).await.unwrap();
        let pin = s.begin_snapshot_read(SnapshotCut::at).await.unwrap();
        tokio::time::timeout(Duration::from_secs(30), churn(&s, 20))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            s.get_in(&pin, Namespace::Meta, &0u32.to_be_bytes())
                .await
                .unwrap(),
            Some(vec![0u8; 512])
        );

        let contrast = tight_store().await;
        contrast
            .db
            .set_reader_stall_policy(ReaderStallPolicy::AbortOldest);
        churn(&contrast, 1).await.unwrap();
        let held = contrast.begin_snapshot_read(SnapshotCut::at).await.unwrap();
        assert!(matches!(
            churn(&contrast, 20).await,
            Err(LiteError::Storage { .. })
        ));
        drop(held);
    }

    #[tokio::test]
    async fn a_pin_from_another_store_is_refused() {
        let a = make_storage().await;
        let b = make_storage().await;
        a.batch_write(&[put(b"k", b"a")]).await.unwrap();
        let pin = a.begin_snapshot_read(SnapshotCut::at).await.unwrap();
        assert!(matches!(
            b.get_in(&pin, Namespace::Meta, b"k").await,
            Err(LiteError::BadRequest { .. })
        ));
        assert!(matches!(
            b.count_in(&pin, Namespace::Meta).await,
            Err(LiteError::BadRequest { .. })
        ));
    }

    /// Every capture sees the state its commit's `at_publish` stored.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn captures_never_see_a_commit_before_its_hook() {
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
        let published = Arc::new(AtomicU64::new(s.db.latest_commit().value()));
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
                writer_storage
                    .batch_write_published(&[put(b"round", &round.to_le_bytes())], &mut hook)
                    .await
                    .unwrap();
                assert!(hook.ran());
            }
            writer_done.store(true, Ordering::SeqCst);
        });

        let readers: Vec<_> = (0..READERS)
            .map(|_| {
                let storage = s.clone();
                let published = Arc::clone(&published);
                let done = Arc::clone(&done);
                tokio::spawn(async move {
                    let mut captures = 0u64;
                    while !done.load(Ordering::SeqCst) {
                        let clock = Arc::clone(&published);
                        let pin = storage
                            .begin_snapshot_read(move |commit| {
                                assert_eq!(
                                    clock.load(Ordering::SeqCst),
                                    commit.value(),
                                    "a capture saw storage before its publication hook"
                                );
                                SnapshotCut::at(commit)
                            })
                            .await
                            .unwrap();
                        assert_eq!(pin.commit(), storage.pinned_txn(&pin).unwrap().commit_id());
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
    }
}
