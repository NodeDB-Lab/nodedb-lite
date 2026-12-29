// SPDX-License-Identifier: Apache-2.0

//! Persisted collection incarnations, and dropping the local state of a
//! collection Origin dropped and created again.
//!
//! Each incarnation lives in the `Meta` namespace under
//! `sync.incarnation:<collection>`: 16 bytes, `wall_ns` then `logical`,
//! both big-endian. One sync session serves one tenant and one database, so
//! the collection name is the whole key. An empty value requires another schema announcement.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::Namespace;
use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::hlc::Hlc;

use crate::engine::fts::coordinator::TextMutationPermit;
#[cfg(feature = "graph")]
use crate::engine::graph::label_clear::ClearLabels;
use crate::nodedb::core::NodeDbLite;
use crate::nodedb::lock_ext::LockExt;
#[cfg(all(feature = "sql", feature = "fts"))]
use crate::query::text_index::PreparedTextPublication;
use crate::storage::engine::StorageEngine;
use crate::storage::snapshot::StructuralEpochBump;
use crate::storage::source_commit::OwnedPreparedSource;

/// Key prefix of a persisted incarnation in the `Meta` namespace.
const INCARNATION_PREFIX: &[u8] = b"sync.incarnation:";

/// Encoded length of an incarnation: two big-endian `u64`s.
const INCARNATION_LEN: usize = 16;

fn incarnation_key(collection: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(INCARNATION_PREFIX.len() + collection.len());
    key.extend_from_slice(INCARNATION_PREFIX);
    key.extend_from_slice(collection.as_bytes());
    key
}

fn encode_incarnation(hlc: Hlc) -> [u8; INCARNATION_LEN] {
    let mut bytes = [0u8; INCARNATION_LEN];
    bytes[..8].copy_from_slice(&hlc.wall_ns.to_be_bytes());
    bytes[8..].copy_from_slice(&hlc.logical.to_be_bytes());
    bytes
}

fn decode_incarnation(bytes: &[u8]) -> Option<Hlc> {
    let wall: [u8; 8] = bytes.get(..8)?.try_into().ok()?;
    let logical: [u8; 8] = bytes.get(8..INCARNATION_LEN)?.try_into().ok()?;
    (bytes.len() == INCARNATION_LEN)
        .then(|| Hlc::new(u64::from_be_bytes(wall), u64::from_be_bytes(logical)))
}

/// Every persisted incarnation, by collection name. An entry that does not
/// decode is skipped with a warning: the next announce answer replaces it.
pub(super) async fn load_incarnations_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
) -> HashMap<String, Hlc> {
    let pairs = match db
        .storage
        .scan_prefix(Namespace::Meta, INCARNATION_PREFIX)
        .await
    {
        Ok(pairs) => pairs,
        Err(error) => {
            tracing::warn!(%error, "SyncDelegate: collection incarnations read failed");
            return HashMap::new();
        }
    };
    let mut held = HashMap::with_capacity(pairs.len());
    for (key, value) in pairs {
        let name = key
            .strip_prefix(INCARNATION_PREFIX)
            .and_then(|name| std::str::from_utf8(name).ok());
        if value.is_empty() {
            continue;
        }
        match (name, decode_incarnation(&value)) {
            (Some(name), Some(hlc)) => {
                held.insert(name.to_string(), hlc);
            }
            _ => tracing::warn!(
                key = %String::from_utf8_lossy(&key),
                "SyncDelegate: skipping a collection incarnation that does not decode"
            ),
        }
    }
    held
}

/// Empty incarnation values retain schema announcement intent across process restarts.
pub(super) async fn load_reannouncements_impl<S: StorageEngine>(db: &NodeDbLite<S>) -> Vec<String> {
    let pairs = match db
        .storage
        .scan_prefix(Namespace::Meta, INCARNATION_PREFIX)
        .await
    {
        Ok(pairs) => pairs,
        Err(error) => {
            tracing::error!(%error, "reading pending collection announcements returned an error");
            return Vec::new();
        }
    };
    pairs
        .into_iter()
        .filter_map(|(key, value)| {
            if !value.is_empty() {
                return None;
            }
            key.strip_prefix(INCARNATION_PREFIX)
                .and_then(|name| std::str::from_utf8(name).ok())
                .map(str::to_string)
        })
        .collect()
}

pub(super) async fn persist_incarnation_impl<S: StorageEngine>(
    db: &NodeDbLite<S>,
    collection: &str,
    incarnation: Option<Hlc>,
) -> NodeDbResult<()> {
    let key = incarnation_key(collection);
    match incarnation {
        Some(hlc) => {
            db.storage
                .put(Namespace::Meta, &key, &encode_incarnation(hlc))
                .await?
        }
        None => db.storage.put(Namespace::Meta, &key, &[]).await?,
    }
    Ok(())
}

impl<S: StorageEngine> NodeDbLite<S> {
    /// Drop `collection`'s local CRDT document and its pending CRDT deltas,
    /// then flush, so a restart does not bring them back. Queues no delta.
    ///
    /// The index entries and text postings of the dropped rows go too. The
    /// edge rows of a graph collection take its node labels with them. The
    /// collection metadata stays: Origin still holds a collection of this
    /// name. Returns the number of pending deltas dropped.
    pub(crate) async fn drop_collection_sync_state(&self, collection: &str) -> NodeDbResult<usize> {
        let _flush_guard = self.flush_lock.lock().await;
        let guard = self.fts_state.admit_mutation().await?;
        #[cfg(all(feature = "sql", feature = "graph"))]
        let _edge_guard = match collection.strip_prefix("__edges__") {
            Some(graph) => Some(self.query_engine.edge_write_gates.lock(graph).await),
            None => None,
        };
        let result = async {
            let forgotten = self
                .crdt
                .lock_or_recover()
                .forget_collection(collection)
                .map_err(NodeDbError::from)?;
            #[cfg(feature = "graph")]
            self.refresh_remote_edge_index(collection)?;
            #[cfg(feature = "graph")]
            if let Some(graph) = collection.strip_prefix("__edges__") {
                self.drop_node_labels(guard.permit(), graph).await?;
            }
            // The forgotten rows store no document version, so their text keeps no history.
            #[cfg(feature = "fts")]
            {
                let stamp = crate::engine::fts::manager::TextStamp::transient(
                    crate::runtime::next_system_ordinal(guard.ordinal_admission()),
                );
                let logical = collection.strip_prefix("__edges__").unwrap_or(collection);
                let rows: Vec<(&str, Option<nodedb_types::Value>)> = forgotten
                    .doc_ids
                    .iter()
                    .map(|id| (id.as_str(), None))
                    .collect();
                let (writes, text_pub) = if rows.is_empty()
                    || crate::nodedb::collection::is_reserved_collection(collection)
                {
                    (Vec::new(), None)
                } else {
                    #[cfg(feature = "sql")]
                    {
                        let (prepared, _) = self
                            .fts_state
                            .manager
                            .lock_or_recover()
                            .prepare_collection_documents_degradable(collection, &rows, stamp)
                            .map_err(NodeDbError::from)?;
                        (
                            vec![
                                crate::engine::fts::checkpoint::checkpoint_incomplete_op()
                                    .map_err(NodeDbError::from)?,
                            ],
                            Some(PreparedTextPublication::new(
                                Arc::clone(&self.fts_state),
                                prepared,
                            )),
                        )
                    }
                    #[cfg(not(feature = "sql"))]
                    {
                        (Vec::new(), None::<()>)
                    }
                };
                OwnedPreparedSource {
                    storage: Arc::clone(&self.storage),
                    registry: Arc::clone(&self.fts_state.commits),
                    writes,
                    publication: (
                        text_pub,
                        StructuralEpochBump::new(&self.fts_state.commits.snapshots, logical),
                    ),
                    #[cfg(not(target_arch = "wasm32"))]
                    queues: Vec::new(),
                    guards: Vec::new(),
                }
                .execute_admitted(guard.permit())
                .await?;
                {
                    let mut manager = self.fts_state.manager.lock_or_recover();
                    if manager.is_suspended(collection) {
                        manager
                            .drop_collection(collection)
                            .map_err(NodeDbError::from)?;
                        manager
                            .ensure_declaration_indices()
                            .map_err(NodeDbError::from)?;
                    }
                }
            }
            self.flush_admitted(guard.permit()).await?;
            Ok(forgotten.mutation_ids.len())
        }
        .await;
        guard.finish(result)
    }

    /// Remove every node label of graph collection `graph`: its source rows
    /// in one batch, then its live labels once that batch commits. The
    /// caller holds `permit`, its source admission, and the edge gate of
    /// `graph`. The commit task holds the admission until the batch resolves.
    #[cfg(feature = "graph")]
    async fn drop_node_labels(&self, permit: &TextMutationPermit, graph: &str) -> NodeDbResult<()> {
        let writes =
            crate::engine::graph::label_clear::collection_deletes(self.storage.as_ref(), graph)
                .await?;
        if writes.is_empty() {
            return Ok(());
        }
        OwnedPreparedSource {
            storage: Arc::clone(&self.storage),
            registry: Arc::clone(&self.fts_state.commits),
            writes,
            publication: ClearLabels::new(
                Arc::clone(&self.csr),
                Arc::clone(&self.csr_published),
                Arc::clone(&self.csr_state),
                Arc::clone(&self.fts_state.commits.snapshots),
                self.memory_for(nodedb_mem::EngineId::Graph),
                graph,
            ),
            #[cfg(not(target_arch = "wasm32"))]
            queues: Vec::new(),
            guards: Vec::new(),
        }
        .execute_admitted(permit)
        .await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use loro::LoroValue;

    use super::*;
    use crate::sync::SyncDelegate;
    use crate::{Encryption, PagedbStorageDefault};

    async fn open(path: &std::path::Path) -> Arc<NodeDbLite<PagedbStorageDefault>> {
        let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
            .await
            .expect("open storage");
        NodeDbLite::open(storage).await.expect("open db")
    }

    #[test]
    fn an_incarnation_round_trips_its_encoding() {
        let hlc = Hlc::new(u64::MAX - 1, 42);
        assert_eq!(decode_incarnation(&encode_incarnation(hlc)), Some(hlc));
        assert_eq!(decode_incarnation(&[0u8; 15]), None);
        assert_eq!(decode_incarnation(&[0u8; 17]), None);
    }

    /// A restart preserves held incarnations and pending schema announcements.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_incarnation_survives_a_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("incarnation.pagedb");
        let orders = Hlc::new(1_700_000_000_000_000_000, 3);
        {
            let db = open(&path).await;
            SyncDelegate::persist_collection_incarnation(&*db, "orders", Some(orders))
                .await
                .expect("persist orders");
            SyncDelegate::persist_collection_incarnation(&*db, "gone", Some(Hlc::new(5, 0)))
                .await
                .expect("persist gone");
            SyncDelegate::persist_collection_incarnation(&*db, "gone", None)
                .await
                .expect("remove gone");
            db.shutdown().await;
        }
        let db = open(&path).await;
        assert_eq!(
            SyncDelegate::pending_collection_reannouncements(&*db).await,
            vec!["gone".to_string()]
        );
        assert_eq!(
            SyncDelegate::load_collection_incarnations(&*db).await,
            HashMap::from([("orders".to_string(), orders)])
        );
        db.shutdown().await;
    }

    /// Dropping a collection's sync state removes its rows and queued
    /// deltas, durably, and leaves every other collection as it was.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_dropped_collection_state_stays_dropped_after_a_restart() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("drop.pagedb");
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

            let dropped = SyncDelegate::drop_collection_sync_state(&*db, "orders")
                .await
                .expect("drop");
            assert_eq!(dropped, 1);
            assert!(!db.crdt.lock_or_recover().exists("orders", "o1"));
            db.shutdown().await;
        }
        let db = open(&path).await;
        {
            let crdt = db.crdt.lock_or_recover();
            assert!(!crdt.exists("orders", "o1"), "the dropped row came back");
            assert!(crdt.exists("users", "u1"));
            assert!(
                crdt.pending_deltas()
                    .iter()
                    .all(|d| d.collection != "orders"),
                "a dropped delta came back"
            );
            assert!(
                crdt.pending_deltas()
                    .iter()
                    .any(|d| d.collection == "users"),
                "the other collection's delta stays queued"
            );
        }
        db.shutdown().await;
    }
}
