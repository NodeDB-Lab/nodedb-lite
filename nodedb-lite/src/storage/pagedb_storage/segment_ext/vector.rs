// SPDX-License-Identifier: Apache-2.0

//! `VectorSegmentExt` over pagedb segments.

use async_trait::async_trait;
use pagedb::vfs::Vfs;
use pagedb::{PagedbError, ReadTxn};

use crate::engine::vector::pagedb_backing::PagedbBacking;
use crate::error::LiteError;
use crate::storage::pagedb_storage::engine::ReadSlot;
use crate::storage::pagedb_storage::types::PagedbStorage;
use crate::storage::pinned_read::PinnedRead;

async fn open_vector_segment_in_txn<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    collection_name: &str,
) -> Result<Option<PagedbBacking>, LiteError> {
    let segment_name = format!("vec/hnsw/{collection_name}");
    let reader = match txn.open_segment(&segment_name).await {
        Ok(r) => r,
        Err(PagedbError::NotFound) => return Ok(None),
        Err(e) => return Err(LiteError::from(e)),
    };
    let backing = PagedbBacking::open(reader).await?;
    Ok(Some(backing))
}

#[async_trait]
impl<V: Vfs + Clone + Send + Sync + 'static> crate::storage::vector_segment_ext::VectorSegmentExt
    for PagedbStorage<V>
where
    <V as Vfs>::LockHandle: Sync,
    <V as Vfs>::File: Sync,
{
    async fn write_vector_segment(
        &self,
        collection_name: &str,
        dim: usize,
        vectors: &[Vec<f32>],
        surrogate_ids: &[u64],
    ) -> Result<(), LiteError> {
        use crate::engine::vector::pagedb_backing::build_ndvs_bytes;
        use pagedb::{RealmId, SegmentKind};

        let ndvs = build_ndvs_bytes(dim, vectors, surrogate_ids)?;

        let realm = RealmId::new([0u8; 16]);
        let segment_name = format!("vec/hnsw/{collection_name}");

        let mut writer = self
            .db
            .create_segment(realm, SegmentKind::Unspecified)
            .await
            .map_err(LiteError::from)?;
        writer.append_bytes(&ndvs).await.map_err(LiteError::from)?;
        let meta = writer.seal().await.map_err(LiteError::from)?;

        let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;

        // Replace if already linked (atomic swap).
        let already_exists = txn.link_segment(&segment_name, &meta).await;
        match already_exists {
            Ok(()) => {}
            Err(PagedbError::AlreadyLinked) => {
                // Use replace_segment to atomically swap old → new.
                txn.replace_segment(&segment_name, &meta)
                    .await
                    .map_err(LiteError::from)?;
            }
            Err(e) => return Err(LiteError::from(e)),
        }

        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }

    async fn open_vector_segment(
        &self,
        collection_name: &str,
    ) -> Result<Option<PagedbBacking>, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        open_vector_segment_in_txn(txn, collection_name).await
    }

    async fn open_vector_segment_in(
        &self,
        pin: &PinnedRead,
        collection_name: &str,
    ) -> Result<Option<PagedbBacking>, LiteError> {
        open_vector_segment_in_txn(self.pinned_txn(pin)?, collection_name).await
    }

    async fn delete_vector_segment(&self, collection_name: &str) -> Result<(), LiteError> {
        let segment_name = format!("vec/hnsw/{collection_name}");
        let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
        match txn.unlink_segment(&segment_name).await {
            Ok(()) => {}
            Err(PagedbError::NotLinked) => return Ok(()), // already gone
            Err(e) => return Err(LiteError::from(e)),
        }
        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_vector::segment_backing::VectorSegmentBacking;
    use pagedb::vfs::memory::MemVfs;

    use crate::storage::engine::StorageEngine;
    use crate::storage::pagedb_storage::PagedbStorage;
    use crate::storage::pinned_read::SharedPin;
    use crate::storage::snapshot::SnapshotCore;
    use crate::storage::snapshot_scope::with_snapshot_scope;
    use crate::storage::vector_segment_ext::VectorSegmentExt;

    #[tokio::test]
    async fn vector_segment_pinned_read_isolates_replace_and_delete() {
        let s = PagedbStorage::<MemVfs>::open_in_memory().await.unwrap();
        s.write_vector_segment("emb", 2, &[vec![1.0, 2.0]], &[10])
            .await
            .unwrap();
        let pin = SharedPin::new(
            s.begin_snapshot_read(&SnapshotCore::for_tests())
                .await
                .unwrap(),
        );
        s.write_vector_segment("emb", 2, &[vec![9.0, 8.0]], &[20])
            .await
            .unwrap();

        let direct = s
            .open_vector_segment_in(&pin, "emb")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(direct.get_vector(0), Some([1.0_f32, 2.0].as_slice()));
        let scoped = with_snapshot_scope(SharedPin::clone(&pin), s.open_vector_segment("emb"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(scoped.get_vector(0), Some([1.0_f32, 2.0].as_slice()));

        s.delete_vector_segment("emb").await.unwrap();
        let after_del = s
            .open_vector_segment_in(&pin, "emb")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(after_del.get_vector(0), Some([1.0_f32, 2.0].as_slice()));
        assert!(s.open_vector_segment("emb").await.unwrap().is_none());
    }
}
