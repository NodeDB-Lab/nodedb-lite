// SPDX-License-Identifier: Apache-2.0

//! The reader one latest-state read runs through: the task's snapshot pin, or a fresh reader.

use pagedb::vfs::Vfs;
use pagedb::{OwnedReadTxn, ReadTxn};

use crate::error::LiteError;
use crate::storage::pagedb_storage::types::PagedbStorage;
use crate::storage::pinned_read::SharedPin;
use crate::storage::snapshot_scope::scoped_pin;

/// Holds the reader [`PagedbStorage::row_reader`] hands out, for one read.
pub(super) struct ReadSlot<'db, V: Vfs + Clone> {
    scope: Option<SharedPin>,
    fresh: Option<ReadTxn<'db, V>>,
}

impl<V: Vfs + Clone> Default for ReadSlot<'_, V> {
    fn default() -> Self {
        Self {
            scope: None,
            fresh: None,
        }
    }
}

impl<V: Vfs + Clone + 'static> PagedbStorage<V> {
    /// The reader for one latest-state read, held in `slot`.
    ///
    /// Inside a snapshot scope that pins this store, it is the pinned reader.
    /// Otherwise it is a fresh reader, which observes completed publication.
    /// Pagedb refuses a fresh reader when a header outcome or durable publication is uncertain.
    /// That keeps reads in receipt order.
    pub(super) async fn row_reader<'s, 'db>(
        &'db self,
        slot: &'s mut ReadSlot<'db, V>,
    ) -> Result<&'s ReadTxn<'db, V>, LiteError> {
        let ReadSlot { scope, fresh } = slot;
        if let Some(pin) = scoped_pin() {
            pin.check_active()?;
            let pin: &'s SharedPin = scope.insert(pin);
            if let Some(txn) = pin.held_txn::<OwnedReadTxn<V>>(self.store_id()) {
                return Ok(txn);
            }
        }
        let txn = self.db.begin_read().await.map_err(LiteError::from)?;
        Ok(&*fresh.insert(txn))
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::Namespace;
    use pagedb::vfs::memory::MemVfs;

    use crate::storage::engine::{KvPair, StorageEngine, WriteOp};
    use crate::storage::pagedb_storage::types::PagedbStorage;
    use crate::storage::pinned_read::{PinnedRead, SharedPin};
    use crate::storage::publish_hook::CommitId;
    use crate::storage::snapshot::SnapshotCore;
    use crate::storage::snapshot_scope::{unscoped, with_snapshot_scope};

    const NS: Namespace = Namespace::Meta;

    async fn make_storage() -> PagedbStorage<MemVfs> {
        PagedbStorage::open_in_memory().await.unwrap()
    }

    fn put(key: &[u8], value: &[u8]) -> WriteOp {
        WriteOp::Put {
            ns: NS,
            key: key.to_vec(),
            value: value.to_vec(),
        }
    }

    fn delete(key: &[u8]) -> WriteOp {
        WriteOp::Delete {
            ns: NS,
            key: key.to_vec(),
        }
    }

    /// A store holding `k=v1` and `d=gone`, and a pin at that commit.
    async fn pinned_store() -> (PagedbStorage<MemVfs>, SharedPin) {
        let s = make_storage().await;
        s.batch_write(&[put(b"k", b"v1"), put(b"d", b"gone")])
            .await
            .unwrap();
        let pin = SharedPin::new(
            s.begin_snapshot_read(&SnapshotCore::for_tests())
                .await
                .unwrap(),
        );
        (s, pin)
    }

    /// A writer on another task commits inside the scope. Every scoped read keeps the pinned commit.
    #[tokio::test]
    async fn scoped_reads_keep_the_pinned_commit() {
        let (s, pin) = pinned_store().await;
        let old: Vec<KvPair> = vec![
            (b"d".to_vec(), b"gone".to_vec()),
            (b"k".to_vec(), b"v1".to_vec()),
        ];
        with_snapshot_scope(pin, async {
            let writer = s.clone();
            tokio::spawn(async move {
                writer
                    .batch_write(&[
                        put(b"k", b"v2"),
                        put(b"k2", b"new"),
                        put(b"k3", b"new"),
                        delete(b"d"),
                    ])
                    .await
            })
            .await
            .unwrap()
            .unwrap();
            tokio::task::yield_now().await;

            assert_eq!(s.get(NS, b"k").await.unwrap(), Some(b"v1".to_vec()));
            assert_eq!(s.get(NS, b"d").await.unwrap(), Some(b"gone".to_vec()));
            assert_eq!(s.get(NS, b"k2").await.unwrap(), None);
            assert_eq!(s.scan_prefix(NS, b"").await.unwrap(), old);
            assert_eq!(s.scan_range(NS, b"", 10).await.unwrap(), old);
            assert_eq!(
                s.scan_range_bounded(NS, None, None, None).await.unwrap(),
                old
            );
            assert_eq!(
                s.scan_keys_range(NS, None, None, 10).await.unwrap(),
                vec![b"d".to_vec(), b"k".to_vec()]
            );
            assert_eq!(s.scan_prefix_bounded(NS, b"", 10).await.unwrap(), old);
            assert_eq!(
                s.scan_prefix_budgeted(NS, b"", 10, 1024)
                    .await
                    .unwrap()
                    .entries,
                old
            );
            assert_eq!(
                s.scan_prefix_from_budgeted(NS, b"", Some(b"d".as_slice()), 10, 1024)
                    .await
                    .unwrap()
                    .entries,
                vec![(b"k".to_vec(), b"v1".to_vec())]
            );
            assert_eq!(s.count(NS).await.unwrap(), 2);
        })
        .await;

        assert_eq!(s.get(NS, b"k").await.unwrap(), Some(b"v2".to_vec()));
        assert_eq!(s.get(NS, b"d").await.unwrap(), None);
        assert_eq!(s.get(NS, b"k2").await.unwrap(), Some(b"new".to_vec()));
        assert_eq!(s.count(NS).await.unwrap(), 3);
    }

    #[tokio::test]
    async fn a_spawned_task_reads_outside_the_scope() {
        let (s, pin) = pinned_store().await;
        s.put(NS, b"k", b"v2").await.unwrap();

        let reader = s.clone();
        let spawned = with_snapshot_scope(SharedPin::clone(&pin), async move {
            tokio::spawn(async move { reader.get(NS, b"k").await }).await
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(spawned, Some(b"v2".to_vec()));

        let reader = s.clone();
        let rescoped = tokio::spawn(with_snapshot_scope(pin, async move {
            reader.get(NS, b"k").await
        }))
        .await
        .unwrap()
        .unwrap();
        assert_eq!(rescoped, Some(b"v1".to_vec()));
    }

    #[tokio::test]
    async fn unscoped_work_reads_the_latest_commit() {
        let (s, pin) = pinned_store().await;
        s.put(NS, b"k", b"v2").await.unwrap();
        with_snapshot_scope(pin, async {
            assert_eq!(
                unscoped(s.get(NS, b"k")).await.unwrap(),
                Some(b"v2".to_vec())
            );
            assert_eq!(s.get(NS, b"k").await.unwrap(), Some(b"v1".to_vec()));
        })
        .await;
    }

    #[tokio::test]
    async fn another_store_reads_its_latest_commit() {
        let (a, pin) = pinned_store().await;
        let b = make_storage().await;
        b.put(NS, b"k", b"b1").await.unwrap();
        with_snapshot_scope(pin, async {
            b.put(NS, b"k", b"b2").await.unwrap();
            assert_eq!(b.get(NS, b"k").await.unwrap(), Some(b"b2".to_vec()));
            assert_eq!(a.get(NS, b"k").await.unwrap(), Some(b"v1".to_vec()));
        })
        .await;

        let unpinned = SharedPin::new(PinnedRead::unpinned(
            SnapshotCore::for_tests().capture(CommitId::new(1)),
        ));
        with_snapshot_scope(unpinned, async {
            a.put(NS, b"k", b"v3").await.unwrap();
            assert_eq!(a.get(NS, b"k").await.unwrap(), Some(b"v3".to_vec()));
        })
        .await;
    }
}
