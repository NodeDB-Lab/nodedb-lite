// SPDX-License-Identifier: Apache-2.0
//! Erasure of one document and every trace of it.

use nodedb_types::error::NodeDbResult;

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::error::{LiteError, TxnError};
use crate::nodedb::LockExt;
use crate::nodedb::NodeDbLite;
use crate::nodedb::convert::loro_value_to_document;
use crate::query::document_ops::purge::{PurgeOutcome, purge_schemaless, purge_strict};
use crate::storage::engine::StorageEngine;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Remove document `id` of `collection` and every trace of it.
    ///
    /// One storage commit removes:
    /// - the CRDT document, or the strict row whose primary key is `id`;
    /// - every bitemporal history version and the latest-version pointer;
    /// - the document's vector in every vector index of the collection,
    ///   with its durable source row and its spans, so compaction removes
    ///   the node even in a bitemporal collection;
    /// - the full-text text, its history, and its id mapping;
    /// - the sparse vectors;
    /// - the secondary-index entries, live and tombstoned;
    /// - the vector and text outbound entries that hold the document's
    ///   values and never left the device.
    ///
    /// Then the purge runs [`Self::flush`], so each derived checkpoint is
    /// rewritten without the document, and [`Self::compact`]. Compaction
    /// removes the freed vector nodes and reclaims the freed pages. With
    /// `LiteConfig::secure_delete`, pagedb overwrites them.
    ///
    /// Local-only mode (`sync_enabled == false`) stores no trace of the
    /// document afterwards.
    ///
    /// Sync mode keeps what Loro merges need:
    /// - The document id stays in the Loro document, as the deletion that
    ///   resolves later operations on it.
    /// - Each queued CRDT delta of the document stays until Origin
    ///   acknowledges it, since each later delta depends on it. Its values
    ///   leave the device with it.
    /// - The old values stay in the local Loro history. The purge clears
    ///   every value with operations, but the operations that wrote the old
    ///   values stay in the oplog and in the stored Loro checkpoint.
    /// - The purge does not compact that history. A compaction drops the
    ///   history before the local frontier. Lite tracks no frontier Origin
    ///   has acknowledged per collection: Origin acknowledges one queued
    ///   delta at a time. So no local state shows that every peer's
    ///   operations rooted before that frontier have arrived. A compaction
    ///   before they arrive makes their import fail, and the collection then
    ///   resyncs from Origin. The values leave the device only at a history
    ///   compaction, or when the collection is dropped.
    /// - A vector or text entry that already left the device stays until
    ///   Origin acknowledges it. The purge queues deletes, so Origin drops
    ///   the vectors and text it holds.
    ///
    /// A strict collection names the row by its single primary-key column:
    /// `id` is the key's text, and an `INT64` key parses it as an integer.
    ///
    /// An absent document is no error. The outcome then reports nothing
    /// removed.
    ///
    /// Inside an open transaction block it fails with an invalid transaction
    /// state error, as [`Self::compact`] does.
    pub async fn document_purge(&self, collection: &str, id: &str) -> NodeDbResult<PurgeOutcome> {
        crate::nodedb::collection::check_user_collection(collection)?;
        if self.fts_state.block_owner.is_caller() {
            return Err(LiteError::from(TxnError::WriteOutsideBlock).into());
        }
        let guard = self.fts_state.admit_mutation().await?;
        let result = self.purge_admitted(guard.permit(), collection, id).await;
        let mut outcome = guard.finish(result)?;
        self.reload_evicted_graphs(collection).await?;
        self.flush().await?;
        outcome.compaction = self.compact().await?;
        Ok(outcome)
    }

    /// Load each evicted vector graph of `collection`.
    ///
    /// A graph evicted before the purge commit published keeps a stored
    /// checkpoint that holds the purged vector. That checkpoint trails the
    /// committed source, so the load rebuilds the graph from the source rows,
    /// which hold no purged vector. The flush that follows stores the
    /// rebuilt checkpoint in place of the old one.
    async fn reload_evicted_graphs(&self, collection: &str) -> NodeDbResult<()> {
        let evicted: Vec<crate::engine::vector::VectorIndexKey> = self
            .vector_state
            .evicted
            .lock_or_recover()
            .iter()
            .filter(|key| key.collection() == collection)
            .cloned()
            .collect();
        for key in evicted {
            drop(crate::engine::vector::resident::lock_resident(&self.vector_state, &key).await?);
        }
        Ok(())
    }

    /// The purge commit of [`Self::document_purge`], under its admission.
    async fn purge_admitted(
        &self,
        permit: &TextMutationPermit,
        collection: &str,
        id: &str,
    ) -> NodeDbResult<PurgeOutcome> {
        if self.strict.schema(collection).is_some() {
            let (mut outcome, pk) =
                purge_strict(&self.query_engine, permit, collection, id).await?;
            // A materialized view holds a copy of the row and of its history.
            outcome.view_rows = self
                .htap
                .erase(permit.ordinal_admission(), collection, &pk, &self.columnar)
                .await?;
            return Ok(outcome);
        }
        if self.columnar.schema(collection)?.is_some() || self.is_kv_collection(collection).await? {
            return Err(LiteError::BadRequest {
                detail: format!(
                    "document_purge removes a document or a strict row, and '{collection}' is a key-value or columnar collection. Delete its rows with SQL DELETE, then call compact()"
                ),
            }
            .into());
        }
        // The catalog decides whether the collection exists. An empty one
        // holds no CRDT state yet, and purges nothing.
        let key = format!("collection:{collection}");
        let cataloged = self
            .storage
            .get(nodedb_types::Namespace::Meta, key.as_bytes())
            .await?
            .is_some()
            || self.implicit_collection_meta(collection).is_some();
        if !cataloged {
            return Err(LiteError::UndefinedObject {
                object: format!("collection \"{collection}\""),
            }
            .into());
        }
        let stored = self.crdt.lock_or_recover().read_document(collection, id);
        let sync = match stored {
            Some(stored) => {
                self.should_sync_doc(collection, &loro_value_to_document(id, &stored)?.fields)
            }
            None => true,
        };
        Ok(purge_schemaless(&self.query_engine, permit, collection, id, sync).await?)
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::value::Value;

    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

    async fn db(sync_enabled: bool) -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.unwrap();
        NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn an_absent_document_reports_nothing_removed() {
        let db = db(false).await;
        db.execute_sql("CREATE COLLECTION docs", &[]).await.unwrap();
        let outcome = db.document_purge("docs", "none").await.unwrap();
        assert!(!outcome.removed_anything(), "{outcome:?}");
        let error = db
            .document_purge("never_created", "none")
            .await
            .expect_err("a collection the catalog does not hold is refused");
        assert_eq!(
            error.code(),
            nodedb_types::error::ErrorCode::UNDEFINED_OBJECT,
            "{error}"
        );
    }

    /// Every byte of every file under `path`.
    #[cfg(not(target_arch = "wasm32"))]
    fn tree_bytes(path: &std::path::Path) -> Vec<u8> {
        let mut bytes = Vec::new();
        let mut pending = vec![path.to_path_buf()];
        while let Some(next) = pending.pop() {
            if next.is_dir() {
                for entry in std::fs::read_dir(&next).unwrap() {
                    pending.push(entry.unwrap().path());
                }
            } else if next.is_file() {
                bytes.extend(std::fs::read(&next).unwrap());
            }
        }
        bytes
    }

    #[cfg(not(target_arch = "wasm32"))]
    fn holds(bytes: &[u8], needle: &str) -> bool {
        bytes
            .windows(needle.len())
            .any(|window| window == needle.as_bytes())
    }

    /// A store whose pages carry no encryption, so its files show stored values.
    #[cfg(not(target_arch = "wasm32"))]
    async fn unencrypted_store(path: &std::path::Path) -> crate::PagedbStorageDefault {
        let vfs = pagedb::vfs::open_default(path).unwrap();
        let options = crate::storage::pagedb_storage::types::lite_open_options(true)
            .with_cipher(pagedb::CipherId::PlaintextMac);
        let db = pagedb::Db::open(
            vfs,
            [0u8; 32],
            4096,
            pagedb::RealmId::new([0u8; 16]),
            options,
        )
        .await
        .unwrap();
        crate::storage::pagedb_storage::PagedbStorage {
            db: std::sync::Arc::new(db),
            snapshot_descriptor: None,
        }
    }

    /// With secure delete on, no store file keeps a byte of a purged value.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn secure_delete_leaves_no_purged_value_in_the_store_files() {
        const FIRST: &str = "wipedmarkerfirstversion";
        const SECOND: &str = "wipedmarkersecondversion";
        const KEPT: &str = "keptmarkerneighbour";
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wiped.pagedb");
        let db = NodeDbLite::open_with_config(
            unencrypted_store(&path).await,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                secure_delete: true,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
            .await
            .unwrap();
        for (id, body) in [("gone", FIRST), ("gone", SECOND), ("kept", KEPT)] {
            let mut doc = Document::new(id);
            doc.set("body", Value::String(body.into()));
            db.document_put("docs", doc).await.unwrap();
        }
        db.flush().await.unwrap();
        let before = tree_bytes(&path);
        assert!(holds(&before, SECOND), "the scan reads stored values");

        let outcome = db.document_purge("docs", "gone").await.unwrap();
        assert!(
            outcome.document && outcome.history_versions >= 2,
            "{outcome:?}"
        );
        db.shutdown().await;
        drop(db);

        let after = tree_bytes(&path);
        assert!(holds(&after, KEPT), "the neighbour stays");
        for marker in [FIRST, SECOND] {
            assert!(!holds(&after, marker), "a store file keeps '{marker}'");
        }
    }

    /// A vector graph evicted before the purge keeps no stored copy of the
    /// purged vector: no store file holds its bytes afterwards.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn a_purge_leaves_no_vector_in_an_evicted_graph() {
        const PURGED: [f32; 4] = [4321.125, -1234.875, 77.0625, -0.5];
        const KEPT: [f32; 4] = [1.0, 2.0, 3.0, 4.0];
        fn bytes(vector: &[f32]) -> Vec<u8> {
            vector
                .iter()
                .flat_map(|value| value.to_le_bytes())
                .collect()
        }
        let holds_vector = |haystack: &[u8], vector: &[f32]| {
            let needle = bytes(vector);
            haystack
                .windows(needle.len())
                .any(|window| window == needle)
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("evicted.pagedb");
        let db = NodeDbLite::open_with_config(
            unencrypted_store(&path).await,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                secure_delete: true,
                ..LiteConfig::default()
            },
        )
        .await
        .unwrap();
        db.execute_sql("CREATE COLLECTION docs", &[]).await.unwrap();
        for (id, vector) in [("gone", PURGED), ("kept", KEPT)] {
            let mut doc = Document::new(id);
            doc.set("body", Value::String(id.into()));
            db.document_put("docs", doc).await.unwrap();
            db.vector_insert("docs", id, &vector, None).await.unwrap();
        }
        db.flush().await.unwrap();
        assert!(db.evict_collections(usize::MAX).await.unwrap() >= 1);
        assert!(
            holds_vector(&tree_bytes(&path), &PURGED),
            "the stored graph holds the vector before the purge"
        );

        let outcome = db.document_purge("docs", "gone").await.unwrap();
        assert_eq!(outcome.vector_indexes, 1, "{outcome:?}");
        let nearest = db
            .vector_search("docs", &PURGED, 5, None, None)
            .await
            .unwrap();
        assert!(nearest.iter().all(|hit| hit.id != "gone"), "{nearest:?}");
        assert!(nearest.iter().any(|hit| hit.id == "kept"), "{nearest:?}");
        db.shutdown().await;
        drop(db);
        let after = tree_bytes(&path);
        assert!(holds_vector(&after, &KEPT), "the neighbour's vector stays");
        assert!(
            !holds_vector(&after, &PURGED),
            "a store file keeps the purged vector"
        );
    }

    #[tokio::test]
    async fn a_purged_document_is_gone_and_others_stay() {
        let db = db(true).await;
        db.execute_sql("CREATE COLLECTION docs", &[]).await.unwrap();
        for id in ["a", "b"] {
            let mut doc = Document::new(id);
            doc.set("body", Value::String(format!("body of {id}")));
            db.document_put("docs", doc).await.unwrap();
        }
        let outcome = db.document_purge("docs", "a").await.unwrap();
        assert!(outcome.document, "{outcome:?}");
        assert!(db.document_get("docs", "a").await.unwrap().is_none());
        assert!(db.document_get("docs", "b").await.unwrap().is_some());
    }
}
