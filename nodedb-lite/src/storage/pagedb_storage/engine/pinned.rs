// SPDX-License-Identifier: Apache-2.0

//! Readers pinned to one published commit.

use std::sync::Arc;

use pagedb::OwnedReadTxn;
use pagedb::vfs::Vfs;

use crate::error::LiteError;
use crate::storage::pagedb_storage::types::PagedbStorage;
use crate::storage::pinned_read::{PinnableTxn, PinnedRead};
use crate::storage::snapshot::SnapshotCore;

impl<V: Vfs + Clone + 'static> PagedbStorage<V> {
    /// This store's identity.
    ///
    /// A pinned read holds a share of the `Db`, so the address stays unique while the pin lives.
    pub(super) fn store_id(&self) -> usize {
        Arc::as_ptr(&self.db).cast::<()>() as usize
    }

    /// Pin a non-abortable reader at the latest published commit and capture its cut from `snapshots`.
    ///
    /// The capture runs inside pagedb reader admission, as `Db::begin_read_owned_with` describes.
    /// It receives the commit the reader pins, so the cut names that commit.
    ///
    /// If `self.db` is poisoned, `ensure_usable()` inside `pagedb::Db::admit_current`
    /// refuses new `begin_snapshot_read` calls, while existing open `PinnedRead` handles
    /// continue reading their pinned commit because `ReadTxn` skips `ensure_usable`.
    pub(super) async fn begin_snapshot_read_rows(
        &self,
        snapshots: &Arc<SnapshotCore>,
    ) -> Result<PinnedRead, LiteError>
    where
        OwnedReadTxn<V>: PinnableTxn,
    {
        let (txn, capture) = self
            .db
            .begin_read_owned_with(true, |commit| snapshots.capture(commit))
            .await
            .map_err(LiteError::from)?;
        Ok(PinnedRead::pinned(self.store_id(), txn, capture))
    }

    /// The reader `pin` holds on this store.
    pub(crate) fn pinned_txn<'p>(
        &self,
        pin: &'p PinnedRead,
    ) -> Result<&'p OwnedReadTxn<V>, LiteError> {
        pin.check_active()?;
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
    use std::sync::Arc;

    use crate::storage::publish_hook::{CommitId, PublishHook, RecordedHook};
    use crate::storage::snapshot::{OrdinalDraws, SnapshotCore};

    /// Runs no in-memory work and publishes the draws it carries.
    struct DrawsHook {
        draws: Arc<OrdinalDraws>,
        ran: bool,
    }

    impl PublishHook for DrawsHook {
        fn at_publish(&mut self, _commit: CommitId) {
            self.ran = true;
        }

        fn ran(&self) -> bool {
            self.ran
        }

        fn draws(&self) -> Option<&OrdinalDraws> {
            Some(&self.draws)
        }
    }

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
        let pin = s
            .begin_snapshot_read(&SnapshotCore::for_tests())
            .await
            .unwrap();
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
        let snapshots = SnapshotCore::for_tests();
        let pin = s.begin_snapshot_read(&snapshots).await.unwrap();
        assert_eq!(pin.commit(), s.db.latest_commit());
        assert_eq!(pin.commit(), s.pinned_txn(&pin).unwrap().commit_id());
        assert!(pin.cut().captured_at_ms > 0);
        assert_eq!(snapshots.open_pins(), 1);

        let mut hook = RecordedHook::default();
        let later = s
            .batch_write_published(&[put(b"k", b"v2")], &mut hook)
            .await
            .unwrap()
            .unwrap();
        assert!(later > pin.commit());
        assert_eq!(pin.cut().commit, s.pinned_txn(&pin).unwrap().commit_id());
        drop(pin);
        assert_eq!(snapshots.open_pins(), 0);
    }

    /// Draws reach a cut only through the publication point of a commit that carries them.
    #[tokio::test]
    async fn a_plain_commit_never_publishes_pending_draws() {
        let s = make_storage().await;
        let snapshots = Arc::new(SnapshotCore::starting_at(0));
        let draws = Arc::new(OrdinalDraws::new(Arc::clone(&snapshots)));
        draws.record(50);
        s.batch_write(&[put(b"k", b"v")]).await.unwrap();
        let before = s.begin_snapshot_read(&snapshots).await.unwrap();
        assert_eq!(before.cut().ordinal, 0, "a plain commit publishes no draw");

        let mut hook = DrawsHook {
            draws: Arc::clone(&draws),
            ran: false,
        };
        s.batch_write_published(&[put(b"k", b"w")], &mut hook)
            .await
            .unwrap();
        assert!(hook.ran());
        let after = s.begin_snapshot_read(&snapshots).await.unwrap();
        assert_eq!(after.cut().ordinal, 50);
        assert_eq!(snapshots.horizon(), 0, "the older pin holds the horizon");
        drop(before);
        assert_eq!(snapshots.horizon(), 50);
        drop(after);
        assert_eq!(snapshots.horizon(), 50);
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
        let options =
            lite_open_options(crate::storage::pagedb_storage::PagedbOpenConfig::default())
                .with_reader_stall_threshold_pages(1);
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
        let pin = s
            .begin_snapshot_read(&SnapshotCore::for_tests())
            .await
            .unwrap();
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
        let held = contrast
            .begin_snapshot_read(&SnapshotCore::for_tests())
            .await
            .unwrap();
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
        let pin = a
            .begin_snapshot_read(&SnapshotCore::for_tests())
            .await
            .unwrap();
        assert!(matches!(
            b.get_in(&pin, Namespace::Meta, b"k").await,
            Err(LiteError::BadRequest { .. })
        ));
        assert!(matches!(
            b.count_in(&pin, Namespace::Meta).await,
            Err(LiteError::BadRequest { .. })
        ));
    }

    /// Every capture pairs its commit with the ordinal that commit published, never a later one.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn captures_pair_each_commit_with_its_published_ordinal() {
        use std::collections::BTreeMap;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, Ordering};

        /// Records the ordinal each commit carried, then publishes it.
        struct Round {
            draws: Arc<OrdinalDraws>,
            ordinal: i64,
            carried: Arc<Mutex<BTreeMap<u64, i64>>>,
            ran: bool,
        }

        impl PublishHook for Round {
            fn at_publish(&mut self, commit: CommitId) {
                self.carried
                    .lock()
                    .unwrap()
                    .insert(commit.value(), self.ordinal);
                self.ran = true;
            }

            fn ran(&self) -> bool {
                self.ran
            }

            fn draws(&self) -> Option<&OrdinalDraws> {
                Some(&self.draws)
            }
        }

        const COMMITS: i64 = 200;
        const READERS: usize = 2;
        let s = make_storage().await;
        let snapshots = Arc::new(SnapshotCore::starting_at(0));
        let carried = Arc::new(Mutex::new(BTreeMap::from([(
            s.db.latest_commit().value(),
            0,
        )])));
        let done = Arc::new(AtomicBool::new(false));

        let writer_storage = s.clone();
        let writer_snapshots = Arc::clone(&snapshots);
        let writer_carried = Arc::clone(&carried);
        let writer_done = Arc::clone(&done);
        let writer = tokio::spawn(async move {
            for round in 1..=COMMITS {
                let draws = Arc::new(OrdinalDraws::new(Arc::clone(&writer_snapshots)));
                let ordinal = round * 10;
                draws.record(ordinal);
                let mut hook = Round {
                    draws,
                    ordinal,
                    carried: Arc::clone(&writer_carried),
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
                let snapshots = Arc::clone(&snapshots);
                let carried = Arc::clone(&carried);
                let done = Arc::clone(&done);
                tokio::spawn(async move {
                    let mut captures = 0u64;
                    while !done.load(Ordering::SeqCst) {
                        let pin = storage.begin_snapshot_read(&snapshots).await.unwrap();
                        assert_eq!(pin.commit(), storage.pinned_txn(&pin).unwrap().commit_id());
                        let expected = carried.lock().unwrap().get(&pin.commit().value()).copied();
                        assert_eq!(
                            expected,
                            Some(pin.cut().ordinal),
                            "a capture paired commit {} with another commit's ordinal",
                            pin.commit().value()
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
        assert_eq!(snapshots.horizon(), COMMITS * 10);
    }

    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn poisoned_handle_refuses_new_snapshots_while_open_pins_keep_reading() {
        use crate::storage::pinned_read::SharedPin;
        use crate::storage::snapshot_scope::with_snapshot_scope;

        struct PanicAfterDurable;

        impl PublishHook for PanicAfterDurable {
            fn after_durable(&mut self, _commit: CommitId) {
                panic!("simulated panic after durable header");
            }

            fn at_publish(&mut self, _commit: CommitId) {}

            fn ran(&self) -> bool {
                false
            }
        }

        let s = make_storage().await;
        s.batch_write(&[put(b"k", b"pre-poison")]).await.unwrap();
        let snapshots = SnapshotCore::for_tests();
        let pin = SharedPin::new(s.begin_snapshot_read(&snapshots).await.unwrap());

        let writer = s.clone();
        let join = tokio::spawn(async move {
            let mut hook = PanicAfterDurable;
            let _ = writer
                .batch_write_published(&[put(b"k", b"unpublished")], &mut hook)
                .await;
        })
        .await;
        assert!(join.is_err(), "panicking after_durable aborts the writer");

        assert_eq!(
            s.get_in(&pin, Namespace::Meta, b"k").await.unwrap(),
            Some(b"pre-poison".to_vec())
        );
        assert_eq!(
            with_snapshot_scope(SharedPin::clone(&pin), s.get(Namespace::Meta, b"k"))
                .await
                .unwrap(),
            Some(b"pre-poison".to_vec())
        );

        assert!(matches!(
            s.begin_snapshot_read(&snapshots).await,
            Err(LiteError::Storage { .. })
        ));
    }
}
