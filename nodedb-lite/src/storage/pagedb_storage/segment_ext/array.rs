// SPDX-License-Identifier: Apache-2.0

//! `ArraySegmentExt` over pagedb segments.

use async_trait::async_trait;
use pagedb::vfs::Vfs;
use pagedb::{PagedbError, ReadTxn};

use crate::error::LiteError;
use crate::storage::pagedb_storage::engine::ReadSlot;
use crate::storage::pagedb_storage::segment_ext::read::open_length_prefixed_segment;
use crate::storage::pagedb_storage::types::PagedbStorage;
use crate::storage::pinned_read::PinnedRead;

async fn open_array_segment_in_txn<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    array_name: &str,
    seg_id: u64,
) -> Result<Option<Box<[u8]>>, LiteError> {
    let segment_name = format!("arr/tile/{array_name}/{seg_id}");
    let label = format!("{array_name}/{seg_id}");
    open_length_prefixed_segment(txn, &segment_name, "array", &label).await
}

#[async_trait]
impl<V: Vfs + Clone + Send + Sync + 'static> crate::storage::array_segment_ext::ArraySegmentExt
    for PagedbStorage<V>
where
    <V as Vfs>::LockHandle: Sync,
    <V as Vfs>::File: Sync,
{
    async fn write_array_segment(
        &self,
        array_name: &str,
        seg_id: u64,
        bytes: &[u8],
    ) -> Result<(), LiteError> {
        use pagedb::{RealmId, SegmentKind};

        // Prepend an 8-byte little-endian length so reads can recover the
        // exact byte count after pagedb pads the last page to a full page size.
        let byte_len = bytes.len() as u64;
        let mut payload = Vec::with_capacity(8 + bytes.len());
        payload.extend_from_slice(&byte_len.to_le_bytes());
        payload.extend_from_slice(bytes);

        let realm = RealmId::new([0u8; 16]);
        let segment_name = format!("arr/tile/{array_name}/{seg_id}");

        let mut writer = self
            .db
            .create_segment(realm, SegmentKind::Unspecified)
            .await
            .map_err(LiteError::from)?;
        writer
            .append_bytes(&payload)
            .await
            .map_err(LiteError::from)?;
        let meta = writer.seal().await.map_err(LiteError::from)?;

        let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;

        // Atomically replace if a segment already exists under this name.
        let link_result = txn.link_segment(&segment_name, &meta).await;
        match link_result {
            Ok(()) => {}
            Err(PagedbError::AlreadyLinked) => {
                txn.replace_segment(&segment_name, &meta)
                    .await
                    .map_err(LiteError::from)?;
            }
            Err(e) => return Err(LiteError::from(e)),
        }

        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }

    async fn open_array_segment(
        &self,
        array_name: &str,
        seg_id: u64,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        open_array_segment_in_txn(txn, array_name, seg_id).await
    }

    async fn open_array_segment_in(
        &self,
        pin: &PinnedRead,
        array_name: &str,
        seg_id: u64,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        open_array_segment_in_txn(self.pinned_txn(pin)?, array_name, seg_id).await
    }

    async fn delete_array_segment(&self, array_name: &str, seg_id: u64) -> Result<(), LiteError> {
        let segment_name = format!("arr/tile/{array_name}/{seg_id}");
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
    use crate::storage::array_segment_ext::ArraySegmentExt;
    use crate::storage::engine::StorageEngine;
    use crate::storage::pagedb_storage::PagedbStorage;
    use crate::storage::pinned_read::SharedPin;
    use crate::storage::snapshot::SnapshotCore;
    use crate::storage::snapshot_scope::with_snapshot_scope;
    use pagedb::vfs::memory::MemVfs;

    #[tokio::test]
    async fn array_segment_pinned_read_isolates_replace_and_delete() {
        let s = PagedbStorage::<MemVfs>::open_in_memory().await.unwrap();
        s.write_array_segment("grid", 7, b"tile-v1").await.unwrap();
        let pin = SharedPin::new(
            s.begin_snapshot_read(&SnapshotCore::for_tests())
                .await
                .unwrap(),
        );
        s.write_array_segment("grid", 7, b"tile-v2").await.unwrap();

        assert_eq!(
            s.open_array_segment_in(&pin, "grid", 7)
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"tile-v1"
        );
        let scoped = with_snapshot_scope(SharedPin::clone(&pin), s.open_array_segment("grid", 7))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(scoped.as_ref(), b"tile-v1");

        s.delete_array_segment("grid", 7).await.unwrap();
        assert_eq!(
            s.open_array_segment_in(&pin, "grid", 7)
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"tile-v1"
        );
        assert!(s.open_array_segment("grid", 7).await.unwrap().is_none());
    }
}
