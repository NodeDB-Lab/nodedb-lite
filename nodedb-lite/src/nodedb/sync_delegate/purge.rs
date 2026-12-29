// SPDX-License-Identifier: Apache-2.0

//! Dropping the local state of a collection Origin purged, and the persisted
//! sync watermark.
//!
//! The watermark lives in the `Meta` namespace under `sync.server_watermark`:
//! one big-endian `u64`, the `server_watermark` of the last handshake whose
//! purge frames this replica applied.

use nodedb_client::traits::document::CollectionPurgedEvent;
use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::sync::wire::CollectionPurgedMsg;

use crate::nodedb::core::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
use crate::storage::engine::StorageEngine;

/// Storage key of the persisted sync watermark.
const META_SYNC_SERVER_WATERMARK: &[u8] = b"sync.server_watermark";

/// Key prefix of a persisted incarnation, as `incarnation.rs` writes it.
const INCARNATION_PREFIX: &[u8] = b"sync.incarnation:";

pub(super) async fn load_server_watermark_impl<S: StorageEngine>(db: &NodeDbLite<S>) -> u64 {
    match db
        .storage
        .get(Namespace::Meta, META_SYNC_SERVER_WATERMARK)
        .await
    {
        Ok(Some(bytes)) => match <[u8; 8]>::try_from(bytes.as_slice()) {
            Ok(raw) => u64::from_be_bytes(raw),
            Err(_) => {
                // A watermark that does not decode names no position: the
                // next handshake replays every purge on record.
                tracing::warn!(
                    len = bytes.len(),
                    "SyncDelegate: the stored sync watermark does not decode; sending 0"
                );
                0
            }
        },
        Ok(None) => 0,
        Err(error) => {
            tracing::warn!(%error, "SyncDelegate: sync watermark read failed; sending 0");
            0
        }
    }
}

pub(super) async fn persist_server_watermark_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    watermark: u64,
) -> NodeDbResult<()> {
    db.storage
        .put(
            Namespace::Meta,
            META_SYNC_SERVER_WATERMARK,
            &watermark.to_be_bytes(),
        )
        .await?;
    Ok(())
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Drop every local state of `collection`, durably, and queue nothing for
    /// Origin: its CRDT documents and pending deltas, its graph edges, every
    /// engine and index that holds it, its metadata, its persisted
    /// incarnation, and its pending outbound writes of every engine.
    ///
    /// Each step is a no-op on state the replica does not hold, so a repeated
    /// call changes nothing.
    pub(crate) async fn drop_collection_local_state(&self, collection: &str) -> NodeDbResult<()> {
        self.drop_collection_sync_state(collection).await?;
        self.drop_collection_sync_state(&format!("__edges__{collection}"))
            .await?;
        #[cfg(feature = "sql")]
        self.query_engine
            .purge_collection_local(collection)
            .await
            .map_err(NodeDbError::from)?;
        self.discard_outbound(collection)
            .await
            .map_err(NodeDbError::from)?;
        let mut key = INCARNATION_PREFIX.to_vec();
        key.extend_from_slice(collection.as_bytes());
        self.storage.delete(Namespace::Meta, &key).await?;
        self.flush().await?;
        Ok(())
    }

    /// Drop the queued outbound writes of `collection` in every engine queue.
    async fn discard_outbound(&self, collection: &str) -> Result<(), crate::error::LiteError> {
        if let Some(queue) = &self.columnar_outbound {
            queue.discard_collection(collection).await?;
        }
        if let Some(queue) = &self.timeseries_outbound {
            queue.discard_collection(collection).await?;
        }
        if let Some(queue) = &self.kv_outbound {
            queue.discard_collection(collection).await?;
        }
        if let Some(queue) = &self.spatial_outbound {
            queue.discard_collection(collection).await?;
        }
        if let Some(queue) = &self.vector_outbound {
            queue.discard_collection(collection).await?;
        }
        if let Some(queue) = &self.fts_outbound {
            queue.discard_collection(collection).await?;
        }
        Ok(())
    }

    /// Apply a `CollectionPurged` from Origin: drop the collection's local
    /// state, then run every `on_collection_purged` handler.
    ///
    /// A replayed notice of the same purge drops nothing more and runs the
    /// handlers again with the same `purge_index`.
    pub(crate) async fn apply_collection_purged(
        &self,
        msg: &CollectionPurgedMsg,
    ) -> NodeDbResult<()> {
        self.drop_collection_local_state(&msg.name).await?;
        let handlers = self.purge_handlers.lock_or_recover().clone();
        for handler in handlers {
            handler(CollectionPurgedEvent {
                tenant_id: msg.tenant_id,
                name: msg.name.clone(),
                purge_index: msg.purge_index,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use loro::LoroValue;
    use nodedb_client::NodeDb;
    use nodedb_types::DatabaseId;
    use nodedb_types::hlc::Hlc;

    use super::*;
    use crate::sync::{SyncCatchUpDelegate, SyncDelegate};
    use crate::{Encryption, PagedbStorageDefault};

    async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
        let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
            .await
            .expect("open storage");
        NodeDbLite::open(storage).await.expect("open db")
    }

    fn purge(name: &str) -> CollectionPurgedMsg {
        CollectionPurgedMsg {
            tenant_id: 1,
            database_id: DatabaseId::DEFAULT,
            name: name.into(),
            purge_index: 42,
            incarnation: Hlc::new(7, 0),
        }
    }

    /// A purge drops the collection's rows, pending deltas and incarnation,
    /// leaves every other collection, survives a restart, and a repeat of
    /// it drops nothing more.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_purge_evicts_the_collection_and_repeats_idempotently() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("purge.pagedb");
        {
            let db = open(&path).await;
            {
                let mut crdt = db.crdt.lock_or_recover();
                crdt.upsert("orders", "o1", &[("n", LoroValue::I64(1))])
                    .expect("o1");
                crdt.upsert("users", "u1", &[("n", LoroValue::I64(2))])
                    .expect("u1");
            }
            db.flush().await.expect("flush");
            SyncDelegate::persist_collection_incarnation(&*db, "orders", Some(Hlc::new(7, 0)))
                .await
                .expect("persist incarnation");

            let fired = Arc::new(AtomicUsize::new(0));
            let seen = Arc::clone(&fired);
            db.on_collection_purged(Arc::new(move |event: CollectionPurgedEvent| {
                assert_eq!(event.name, "orders");
                assert_eq!(event.purge_index, 42);
                seen.fetch_add(1, Ordering::SeqCst);
            }))
            .await
            .expect("register handler");

            SyncCatchUpDelegate::purge_collection(&*db, &purge("orders"))
                .await
                .expect("purge");
            SyncCatchUpDelegate::purge_collection(&*db, &purge("orders"))
                .await
                .expect("repeat purge");
            assert_eq!(fired.load(Ordering::SeqCst), 2);
            db.shutdown().await;
        }
        let db = open(&path).await;
        {
            let crdt = db.crdt.lock_or_recover();
            assert!(!crdt.exists("orders", "o1"), "the purged row came back");
            assert!(crdt.exists("users", "u1"), "another collection lost a row");
            assert!(
                crdt.pending_deltas()
                    .iter()
                    .all(|d| d.collection != "orders"),
                "a purged delta came back"
            );
        }
        assert!(
            !SyncDelegate::load_collection_incarnations(&*db)
                .await
                .contains_key("orders"),
            "the purged incarnation came back"
        );
        assert!(
            SyncDelegate::pending_collection_reannouncements(&*db)
                .await
                .is_empty(),
            "a purge asks for no announce"
        );
        db.shutdown().await;
    }

    /// The watermark survives a restart, and a fresh replica reads 0.
    #[tokio::test(flavor = "multi_thread")]
    async fn the_server_watermark_is_persisted() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("watermark.pagedb");
        {
            let db = open(&path).await;
            assert_eq!(SyncCatchUpDelegate::load_server_watermark(&*db).await, 0);
            SyncCatchUpDelegate::persist_server_watermark(&*db, 91)
                .await
                .expect("persist watermark");
            db.shutdown().await;
        }
        let db = open(&path).await;
        assert_eq!(SyncCatchUpDelegate::load_server_watermark(&*db).await, 91);
        db.shutdown().await;
    }
}
