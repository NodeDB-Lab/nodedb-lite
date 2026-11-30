// SPDX-License-Identifier: Apache-2.0

//! `GraphSegmentExt` implementation for `PagedbStorage<V>`.
//!
//! One pagedb segment per graph collection, storing the full CSR adjacency
//! checkpoint as a single blob.  Segment name: `graph/csr/{collection}`.
//!
//! ## Segment index (B+ tree)
//!
//! pagedb's `ReadTxn::list_segments` returns `SegmentMeta` structs but does
//! not expose the segment names.  Rather than adding a gap to pagedb, we
//! maintain a small auxiliary index in the B+ tree under `Namespace::Graph`:
//!
//! - Key: `graph:_seg_idx:{collection}` → empty value (presence = segment exists)
//!
//! `write_graph_segment` inserts this sentinel; `delete_graph_segment` removes
//! it.  The restore path in `nodedb/core/open.rs` can enumerate segments via
//! the existing `META_CSR_COLLECTIONS` B+ tree key and simply prefer the
//! segment path over the legacy KV blob.
//!
//! ## Page envelope
//!
//! Uses the same 8-byte little-endian length-prefix as the FTS and columnar
//! segment impls to survive pagedb's page-boundary zero-padding.

#[cfg(not(target_arch = "wasm32"))]
use async_trait::async_trait;
#[cfg(not(target_arch = "wasm32"))]
use nodedb_types::Namespace;
#[cfg(not(target_arch = "wasm32"))]
use pagedb::vfs::Vfs;
#[cfg(not(target_arch = "wasm32"))]
use pagedb::{ReadTxn, RealmId, SegmentKind};

#[cfg(not(target_arch = "wasm32"))]
use crate::error::LiteError;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::graph_segment_ext::GraphSegmentExt;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pagedb_storage::PagedbStorage;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pagedb_storage::engine::ReadSlot;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pagedb_storage::segment_ext::read::open_length_prefixed_segment;
#[cfg(not(target_arch = "wasm32"))]
use crate::storage::pinned_read::PinnedRead;

/// pagedb segment name prefix for CSR adjacency segments.
#[cfg(not(target_arch = "wasm32"))]
const GRAPH_SEG_PREFIX: &str = "graph/csr/";

/// B+ tree key prefix for the auxiliary segment index sentinel keys.
#[cfg(not(target_arch = "wasm32"))]
const GRAPH_SEG_IDX_PREFIX: &str = "graph:_seg_idx:";

#[cfg(not(target_arch = "wasm32"))]
async fn open_graph_segment_in_txn<V: Vfs + Clone>(
    txn: &ReadTxn<'_, V>,
    collection: &str,
) -> Result<Option<Box<[u8]>>, LiteError> {
    let segment_name = format!("{GRAPH_SEG_PREFIX}{collection}");
    open_length_prefixed_segment(txn, &segment_name, "graph", collection).await
}

#[cfg(not(target_arch = "wasm32"))]
#[async_trait]
impl<V: Vfs + Clone + Send + Sync + 'static> GraphSegmentExt for PagedbStorage<V>
where
    <V as Vfs>::LockHandle: Sync,
    <V as Vfs>::File: Sync,
{
    async fn write_graph_segment(&self, collection: &str, bytes: &[u8]) -> Result<(), LiteError> {
        // Prepend an 8-byte little-endian length so reads can recover the
        // exact byte count after pagedb pads the last page to a full page size.
        let byte_len = bytes.len() as u64;
        let mut payload = Vec::with_capacity(8 + bytes.len());
        payload.extend_from_slice(&byte_len.to_le_bytes());
        payload.extend_from_slice(bytes);

        let realm = RealmId::new([0u8; 16]);
        let segment_name = format!("{GRAPH_SEG_PREFIX}{collection}");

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

        // Write the auxiliary segment-index sentinel to the B+ tree.
        let sentinel_key = format!("{GRAPH_SEG_IDX_PREFIX}{collection}");
        txn.put(
            &crate::storage::pagedb_storage::prefix_key(Namespace::Graph, sentinel_key.as_bytes()),
            &[],
        )
        .await
        .map_err(LiteError::from)?;

        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }

    async fn open_graph_segment(&self, collection: &str) -> Result<Option<Box<[u8]>>, LiteError> {
        let mut slot = ReadSlot::default();
        let txn = self.row_reader(&mut slot).await?;
        open_graph_segment_in_txn(txn, collection).await
    }

    async fn open_graph_segment_in(
        &self,
        pin: &PinnedRead,
        collection: &str,
    ) -> Result<Option<Box<[u8]>>, LiteError> {
        open_graph_segment_in_txn(self.pinned_txn(pin)?, collection).await
    }

    async fn delete_graph_segment(&self, collection: &str) -> Result<(), LiteError> {
        let segment_name = format!("{GRAPH_SEG_PREFIX}{collection}");
        let mut txn = self.db.begin_write().await.map_err(LiteError::from)?;
        match txn.unlink_segment(&segment_name).await {
            Ok(()) => {}
            Err(pagedb::PagedbError::NotLinked) => {}
            Err(e) => return Err(LiteError::from(e)),
        }

        // Remove the auxiliary segment-index sentinel from the B+ tree.
        let sentinel_key = format!("{GRAPH_SEG_IDX_PREFIX}{collection}");
        txn.delete(&crate::storage::pagedb_storage::prefix_key(
            Namespace::Graph,
            sentinel_key.as_bytes(),
        ))
        .await
        .map_err(LiteError::from)?;

        txn.commit().await.map(|_| ()).map_err(LiteError::from)
    }
}

// ─── Tests ───────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use crate::storage::engine::StorageEngine;
    use crate::storage::graph_segment_ext::GraphSegmentExt;
    use crate::storage::pagedb_storage::PagedbStorage;
    use pagedb::vfs::memory::MemVfs;

    async fn make_storage() -> PagedbStorage<MemVfs> {
        PagedbStorage::open_in_memory().await.unwrap()
    }

    #[tokio::test]
    async fn graph_segment_roundtrip() {
        let s = make_storage().await;
        let payload: Vec<u8> = (0u8..=255).cycle().take(5000).collect();

        s.write_graph_segment("social_graph", &payload)
            .await
            .unwrap();

        let got = s
            .open_graph_segment("social_graph")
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
    async fn graph_segment_open_missing_returns_none() {
        let s = make_storage().await;
        let result = s.open_graph_segment("nonexistent").await.unwrap();
        assert!(result.is_none());
    }

    #[tokio::test]
    async fn graph_segment_delete_removes_segment() {
        let s = make_storage().await;
        s.write_graph_segment("col", b"some csr data")
            .await
            .unwrap();
        s.delete_graph_segment("col").await.unwrap();

        let result = s.open_graph_segment("col").await.unwrap();
        assert!(result.is_none(), "segment must be gone after delete");
    }

    #[tokio::test]
    async fn graph_segment_delete_nonexistent_is_noop() {
        let s = make_storage().await;
        s.delete_graph_segment("ghost").await.unwrap();
    }

    #[tokio::test]
    async fn graph_segment_replace_updates_content() {
        let s = make_storage().await;
        s.write_graph_segment("col", b"original").await.unwrap();
        s.write_graph_segment("col", b"updated").await.unwrap();

        let got = s
            .open_graph_segment("col")
            .await
            .unwrap()
            .expect("segment must exist");
        assert_eq!(got.as_ref(), b"updated", "second write must replace first");
    }

    #[tokio::test]
    async fn graph_segment_roundtrip_large_payload() {
        let s = make_storage().await;
        // Payload large enough to span multiple pagedb pages.
        let payload: Vec<u8> = (0u8..=255).cycle().take(128 * 1024).collect();
        s.write_graph_segment("large_col", &payload).await.unwrap();
        let got = s
            .open_graph_segment("large_col")
            .await
            .unwrap()
            .expect("segment must exist");
        assert_eq!(got.len(), payload.len());
        assert_eq!(got.as_ref(), payload.as_slice());
    }

    #[tokio::test]
    async fn graph_segment_as_graph_segment_ext_is_some() {
        let s = make_storage().await;
        assert!(
            s.as_graph_segment_ext().is_some(),
            "PagedbStorage must return Some from as_graph_segment_ext"
        );
    }

    #[tokio::test]
    async fn graph_segment_pinned_read_isolates_replace_and_delete() {
        use crate::storage::pinned_read::SharedPin;
        use crate::storage::snapshot::SnapshotCore;
        use crate::storage::snapshot_scope::with_snapshot_scope;

        let s = make_storage().await;
        s.write_graph_segment("g", b"csr-v1").await.unwrap();
        let pin = SharedPin::new(
            s.begin_snapshot_read(&SnapshotCore::for_tests())
                .await
                .unwrap(),
        );
        s.write_graph_segment("g", b"csr-v2").await.unwrap();

        assert_eq!(
            s.open_graph_segment_in(&pin, "g")
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"csr-v1"
        );
        let scoped = with_snapshot_scope(SharedPin::clone(&pin), s.open_graph_segment("g"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(scoped.as_ref(), b"csr-v1");

        s.delete_graph_segment("g").await.unwrap();
        assert_eq!(
            s.open_graph_segment_in(&pin, "g")
                .await
                .unwrap()
                .unwrap()
                .as_ref(),
            b"csr-v1"
        );
        assert!(s.open_graph_segment("g").await.unwrap().is_none());
    }
}
