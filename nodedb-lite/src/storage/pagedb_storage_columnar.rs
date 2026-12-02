// SPDX-License-Identifier: Apache-2.0

//! `ColumnarSegmentExt` implementation for `PagedbStorage<V>`.
//!
//! One pagedb segment per `(collection, segment_id)` pair, storing the
//! compressed columnar bytes produced by `nodedb_columnar::SegmentWriter`.
//! Segment name: `col/seg/{collection}/{segment_id}`.
//!
//! ## Key split
//!
//! | Data | Storage |
//! |------|---------|
//! | `{collection}:seg:{id}` bytes | pagedb segment (`col/seg/{collection}/{id}`) |
//! | `{collection}:state` engine state, delete bitmaps, version stamps | B+ tree (`Namespace::Columnar`) |
//! | `{collection}:meta` segment list | B+ tree (`Namespace::Columnar`) |
//! | Schema in `Namespace::Meta` | B+ tree |
//!
//! Segment metadata already carries the full ordered list of segment IDs, so
//! no auxiliary sentinel index is needed (unlike the FTS path).
//!
//! ## Page envelope
//!
//! Uses the same 8-byte little-endian length-prefix as the FTS and array
//! segment impls to survive pagedb's page-boundary zero-padding.  The bytes
//! the columnar engine sees are pristine `nodedb_columnar` NDBS bytes —
//! format-bit-identical to what Origin writes to plain NDBS files.

#[cfg(not(target_arch = "wasm32"))]
use async_trait::async_trait;
#[cfg(not(target_arch = "wasm32"))]
use pagedb::vfs::Vfs;
#[cfg(not(target_arch = "wasm32"))]
use pagedb::{ReadTxn, RealmId, SegmentKind};

#[cfg(not(target_arch = "wasm32"))]
use crate::error::LiteError;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::columnar_segment_ext::ColumnarSegmentExt;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pagedb_storage::PagedbStorage;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pagedb_storage::engine::ReadSlot;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pagedb_storage::segment_ext::read::open_length_prefixed_segment;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pinned_read::PinnedRead;

/// pagedb segment name prefix for columnar segments.
#[cfg(not(target_arch = "wasm32"))]
const COL_SEG_PREFIX: &str = "col/seg/";

#[cfg(not(target_arch = "wasm32"))]
async fn open_columnar_segment_in_txn<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    collection: &str,
    segment_id: u32,
) -> Result<Option<Box<[u8]>>, LiteError> {
    let segment_name = format!("{COL_SEG_PREFIX}{collection}/{segment_id}");
    let label = format!("{collection}/{segment_id}");
    open_length_prefixed_segment(txn, &segment_name, "columnar", &label).await
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait]
impl<V: Vfs + Clone + Send + Sync + 'static> ColumnarSegmentExt for PagedbStorage<V>
where
    <V as Vfs>::LockHandle: Sync,
    <V as Vfs>::File: Sync,
{
    async fn write_columnar_segment(
        &self,
        collection: &str,
        segment_id: u32,
        bytes: &[u8],
    ) -> Result<(), LiteError> {
        // Prepend an 8-byte little-endian length so reads can recover the
        // exact byte count after pagedb pads the last page to a full page size.
        let byte_len = bytes.len() as u64;
        let mut payload = Vec::with_capacity(8 + bytes.len());
        payload.extend_from_slice(&byte_len.to_le_bytes());
        payload.extend_from_slice(bytes);

        let realm = RealmId::new([0u8; 16]);
        let segment_name = format!("{COL_SEG_PREFIX}{collection}/{segment_id}");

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
            Err(pagedb::PagedbError::AlreadyLinked) => {
                txn.replace_segment(&segment_name, &meta)
                    .await
                    .map_err(LiteError::from)?;
            }
            Err(e) => return Err(LiteError::from(e)),
        }

        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }

    async fn open_columnar_segment(
        &self,
        collection: &str,
        segment_id: u32,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        open_columnar_segment_in_txn(txn, collection, segment_id).await
    }

    async fn open_columnar_segment_in(
        &self,
        pin: &PinnedRead,
        collection: &str,
        segment_id: u32,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        open_columnar_segment_in_txn(self.pinned_txn(pin)?, collection, segment_id).await
    }

    async fn delete_columnar_segment(
        &self,
        collection: &str,
        segment_id: u32,
    ) -> Result<(), LiteError> {
        let segment_name = format!("{COL_SEG_PREFIX}{collection}/{segment_id}");
        let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
        match txn.unlink_segment(&segment_name).await {
            Ok(()) => {}
            Err(pagedb::PagedbError::NotLinked) => {}
            Err(e) => return Err(LiteError::from(e)),
        }
        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use crate::storage::columnar_segment_ext::ColumnarSegmentExt;
    use crate::storage::engine::StorageEngine;
    use crate::storage::pagedb_storage::PagedbStorage;
    use pagedb::vfs::memory::MemVfs;

    async fn make_storage() -> PagedbStorage<MemVfs> {
        PagedbStorage::open_in_memory().await.unwrap()
    }

    #[tokio::test]
    async fn columnar_segment_as_columnar_segment_ext_is_some() {
        let s = make_storage().await;
        assert!(
            s.as_columnar_segment_ext().is_some(),
            "PagedbStorage must return Some from as_columnar_segment_ext"
        );
    }

    #[tokio::test]
    async fn columnar_segment_roundtrip() {
        let s = make_storage().await;
        let payload: Vec<u8> = (0u8..=255).cycle().take(5000).collect();

        s.write_columnar_segment("metrics", 1, &payload)
            .await
            .unwrap();

        let got = s
            .open_columnar_segment("metrics", 1)
            .await
            .unwrap()
            .expect("segment must exist after write");

        assert_eq!(
            got.as_ref(),
            payload.as_slice(),
            "round-trip bytes must match"
        );
    }

    #[tokio::test]
    async fn columnar_segment_open_missing_returns_none() {
        let s = make_storage().await;
        let result = s.open_columnar_segment("nonexistent", 99).await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn columnar_segment_delete_removes_segment() {
        let s = make_storage().await;
        s.write_columnar_segment("events", 1, b"some column data")
            .await
            .unwrap();
        s.delete_columnar_segment("events", 1).await.unwrap();

        let result = s.open_columnar_segment("events", 1).await.unwrap();
        assert!(result.is_none(), "segment must be gone after delete");
    }

    #[tokio::test]
    async fn columnar_segment_delete_nonexistent_is_noop() {
        let s = make_storage().await;
        s.delete_columnar_segment("ghost", 42).await.unwrap();
    }

    #[tokio::test]
    async fn columnar_segment_replace_updates_content() {
        let s = make_storage().await;
        s.write_columnar_segment("readings", 1, b"original data")
            .await
            .unwrap();
        s.write_columnar_segment("readings", 1, b"updated data")
            .await
            .unwrap();

        let got = s
            .open_columnar_segment("readings", 1)
            .await
            .unwrap()
            .expect("segment must exist");
        assert_eq!(
            got.as_ref(),
            b"updated data",
            "second write must replace first"
        );
    }

    #[tokio::test]
    async fn columnar_segment_roundtrip_large_payload() {
        let s = make_storage().await;
        // Payload large enough to span multiple pagedb pages.
        let payload: Vec<u8> = (0u8..=255).cycle().take(128 * 1024).collect();
        s.write_columnar_segment("large", 5, &payload)
            .await
            .unwrap();
        let got = s
            .open_columnar_segment("large", 5)
            .await
            .unwrap()
            .expect("segment must exist");
        assert_eq!(got.len(), payload.len());
        assert_eq!(got.as_ref(), payload.as_slice());
    }

    #[tokio::test]
    async fn columnar_segment_multiple_collections_isolated() {
        let s = make_storage().await;
        s.write_columnar_segment("col_a", 1, b"data for col_a seg 1")
            .await
            .unwrap();
        s.write_columnar_segment("col_b", 1, b"data for col_b seg 1")
            .await
            .unwrap();
        s.write_columnar_segment("col_a", 2, b"data for col_a seg 2")
            .await
            .unwrap();

        let a1 = s
            .open_columnar_segment("col_a", 1)
            .await
            .unwrap()
            .expect("col_a/1 must exist");
        let b1 = s
            .open_columnar_segment("col_b", 1)
            .await
            .unwrap()
            .expect("col_b/1 must exist");
        let a2 = s
            .open_columnar_segment("col_a", 2)
            .await
            .unwrap()
            .expect("col_a/2 must exist");

        assert_eq!(a1.as_ref(), b"data for col_a seg 1");
        assert_eq!(b1.as_ref(), b"data for col_b seg 1");
        assert_eq!(a2.as_ref(), b"data for col_a seg 2");
    }

    #[tokio::test]
    async fn columnar_segment_pinned_read_sees_pre_replace_and_pre_delete_bytes() {
        use crate::storage::pinned_read::SharedPin;
        use crate::storage::snapshot::SnapshotCore;
        use crate::storage::snapshot_scope::with_snapshot_scope;

        let s = make_storage().await;
        s.write_columnar_segment("pinned", 1, b"v1").await.unwrap();
        let pin = SharedPin::new(
            s.begin_snapshot_read(&SnapshotCore::for_tests())
                .await
                .unwrap(),
        );
        s.write_columnar_segment("pinned", 1, b"v2").await.unwrap();

        assert_eq!(
            s.open_columnar_segment_in(&pin, "pinned", 1)
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"v1"
        );
        let scoped =
            with_snapshot_scope(SharedPin::clone(&pin), s.open_columnar_segment("pinned", 1))
                .await
                .unwrap()
                .unwrap();
        assert_eq!(scoped.as_ref(), b"v1");

        s.delete_columnar_segment("pinned", 1).await.unwrap();
        assert_eq!(
            s.open_columnar_segment_in(&pin, "pinned", 1)
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"v1"
        );
        assert!(
            s.open_columnar_segment("pinned", 1)
                .await
                .unwrap()
                .is_none()
        );
    }
}
