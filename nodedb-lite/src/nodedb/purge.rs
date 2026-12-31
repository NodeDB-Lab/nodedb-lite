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
        self.flush().await?;
        outcome.compaction = self.compact().await?;
        Ok(outcome)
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
            #[cfg(feature = "columnar")]
            {
                outcome.view_rows = self
                    .htap
                    .erase(permit, collection, &pk, &self.query_engine)
                    .await?;
            }
            #[cfg(not(feature = "columnar"))]
            let _ = &pk;
            return Ok(outcome);
        }
        #[cfg(feature = "columnar")]
        let is_columnar = self.columnar.schema(collection)?.is_some();
        #[cfg(not(feature = "columnar"))]
        let is_columnar = false;
        if is_columnar || self.is_kv_collection(collection).await? {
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
        let options = crate::storage::pagedb_storage::types::lite_open_options(
            crate::storage::pagedb_storage::PagedbOpenConfig {
                secure_delete: true,
                ..crate::storage::pagedb_storage::PagedbOpenConfig::default()
            },
        )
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
        crate::storage::pagedb_storage::PagedbStorage::from_db(db, None)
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

    /// What runs between the delete of a document and its purge.
    #[cfg(not(target_arch = "wasm32"))]
    #[derive(Debug)]
    enum Step {
        Flush,
        Evict,
    }

    /// The stored graph of `collection`: the vector of every node, its bindings and its spans.
    #[cfg(not(target_arch = "wasm32"))]
    async fn stored_graph(
        db: &NodeDbLite<crate::PagedbStorageDefault>,
        collection: &str,
    ) -> (Vec<Vec<f32>>, usize, usize) {
        use crate::engine::vector::checkpoint::{backing_name, decode_checkpoint};
        use crate::storage::{engine::StorageEngine, vector_segment_ext::VectorSegmentExt};
        use nodedb_vector::segment_backing::VectorSegmentBacking;

        let key = crate::engine::vector::VectorIndexKey::new(collection, "emb");
        let raw = key.checkpoint_key().unwrap();
        let envelope = db.storage.get(nodedb_types::Namespace::Vector, &raw).await;
        let graph = decode_checkpoint(&raw, &envelope.unwrap().unwrap()).unwrap();
        let name = backing_name(&key, &graph.stamp).unwrap();
        let segment = db.storage.open_vector_segment(&name).await;
        let segment = segment.unwrap().unwrap();
        let vectors = (0..u32::try_from(segment.len()).unwrap())
            .map(|node| segment.get_vector(node).unwrap().to_vec())
            .collect();
        (vectors, graph.bindings.len(), graph.spans.len())
    }

    /// Delete documents `1` and `2` of `docs`, run `steps`, then purge `1`.
    ///
    /// The stored graph of `graph` loses the vector and the span of `1`. `graph`
    /// is `docs` or its materialized view `docs_view`. A bitemporal collection
    /// keeps those of `2`, which a search at a past cut reads. A view has no history.
    #[cfg(not(target_arch = "wasm32"))]
    async fn purge_after_delete(create: &str, graph: &str, steps: &[Step]) {
        const PURGED: [f32; 4] = [4321.125, -1234.875, 77.0625, -0.5];
        const DELETED: [f32; 4] = [5.0, 6.0, 7.0, 8.0];
        const KEPT: [f32; 4] = [1.0, 2.0, 3.0, 4.0];
        let files_hold_it = |path: &std::path::Path| {
            let purged: Vec<u8> = PURGED.iter().flat_map(|x| x.to_le_bytes()).collect();
            let files = tree_bytes(path);
            files.windows(purged.len()).any(|window| window == purged)
        };
        let case = format!("{create}, {graph}, {steps:?}");
        let strict = create.contains("strict");
        let bitemporal = create.contains("bitemporal");
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("deleted.pagedb");
        let config = LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            secure_delete: true,
            ..LiteConfig::default()
        };
        let db = NodeDbLite::open_with_config(unencrypted_store(&path).await, config)
            .await
            .unwrap();
        db.execute_sql(create, &[]).await.unwrap();
        if graph != "docs" {
            let view = format!("CREATE MATERIALIZED VIEW {graph} FROM docs");
            db.execute_sql(&view, &[]).await.unwrap();
        }
        for (id, vector) in [("1", PURGED), ("2", DELETED), ("3", KEPT)] {
            if strict {
                // A bitemporal row starts with its system time and its valid time.
                let times = [0, 0, i64::MAX].map(Value::Integer).to_vec();
                let mut row = if bitemporal { times } else { Vec::new() };
                let vector = vector.map(|x| Value::Float(x.into())).to_vec();
                row.extend([Value::String(id.into()), Value::Array(vector)]);
                db.strict_insert("docs", &row).await.unwrap();
            } else {
                let inserted = db.vector_insert_field("docs", "emb", id, &vector, None);
                inserted.await.unwrap();
            }
        }
        for id in ["1", "2"] {
            if strict {
                let id = Value::String(id.into());
                assert!(db.strict_delete("docs", &id).await.unwrap());
            } else {
                db.document_delete("docs", id).await.unwrap();
            }
        }
        for step in steps {
            match step {
                Step::Flush => db.flush().await.unwrap(),
                Step::Evict => assert!(db.evict_collections(usize::MAX).await.unwrap() >= 1),
            }
        }
        let (vectors, bindings, _) = stored_graph(&db, graph).await;
        assert_eq!(vectors, [PURGED, DELETED, KEPT], "before: {case}");
        assert_eq!(bindings, 1, "the deletes unbound `1` and `2`: {case}");
        assert!(files_hold_it(&path), "the scan reads vectors: {case}");

        let outcome = db.document_purge("docs", "1").await.unwrap();
        assert_eq!(outcome.vector_indexes, 0, "{case}: {outcome:?}");
        let expected = if graph == "docs" && bitemporal {
            (vec![DELETED.to_vec(), KEPT.to_vec()], 1, 2)
        } else {
            (vec![KEPT.to_vec()], 1, 0)
        };
        assert_eq!(stored_graph(&db, graph).await, expected, "after: {case}");
        db.shutdown().await;
        drop(db);
        assert!(
            !files_hold_it(&path),
            "a store file keeps the purged vector: {case}"
        );
    }

    #[cfg(not(target_arch = "wasm32"))]
    const HISTORY: &str = "CREATE COLLECTION docs WITH (bitemporal=true)";
    #[cfg(not(target_arch = "wasm32"))]
    const STRICT_HISTORY: &str = "CREATE COLLECTION docs \
        (id TEXT NOT NULL PRIMARY KEY, emb VECTOR(4)) WITH storage = 'strict', bitemporal = true";

    /// A delete took the document out of the index before the eviction stored
    /// its graph. The purge still erases the vector from that graph.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn a_purge_after_a_delete_leaves_no_vector_in_an_evicted_graph() {
        for create in [HISTORY, STRICT_HISTORY] {
            purge_after_delete(create, "docs", &[Step::Evict]).await;
            purge_after_delete(create, "docs", &[Step::Flush, Step::Evict]).await;
        }
    }

    /// The same purge erases the vector from the evicted graph of a materialized view.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn a_purge_after_a_delete_leaves_no_vector_in_an_evicted_view_graph() {
        purge_after_delete(STRICT_HISTORY, "docs_view", &[Step::Evict]).await;
    }

    /// The same purge with the graph in memory, and in a collection without history.
    #[cfg(not(target_arch = "wasm32"))]
    #[tokio::test]
    async fn a_purge_after_a_delete_leaves_no_vector_in_other_graphs() {
        purge_after_delete(HISTORY, "docs", &[Step::Flush]).await;
        let plain = "CREATE COLLECTION docs";
        purge_after_delete(plain, "docs", &[Step::Flush, Step::Evict]).await;
        // This flush drops the ended spans in memory, so the stored graph trails.
        // The purge has to load the graph, or the old one stays stored.
        purge_after_delete(plain, "docs", &[Step::Evict, Step::Flush]).await;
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
