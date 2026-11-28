// SPDX-License-Identifier: Apache-2.0

//! The version purge of `NodeDbLite::flush`.
//!
//! The purge horizon is the store's snapshot horizon: the lowest open
//! snapshot pin, or the published ordinal high-water when no pin is open.
//!
//! Each columnar collection flushes its memtable when it reached its
//! threshold, purges every row version below its horizon, compacts the
//! segments the purge thinned, and persists its state when it changed. A
//! collection that is not bitemporal purges at the horizon. A bitemporal
//! one keeps its whole history: Lite has no audit window on a columnar
//! collection, and Origin keeps all history without one.
//!
//! Each HNSW index, each R-tree, and each text index keeps the entries its
//! writes ended. The purge drops them below the same horizon for a
//! collection that is not bitemporal, and none for a bitemporal one, which
//! keeps its whole history as its columnar rows do.
//!
//! A text write that stores no durable document version ends its text
//! transiently. The purge drops each transient ended text at or below the
//! horizon in every collection, bitemporal ones included, and releases its
//! memory.

use std::collections::HashMap;

use nodedb_types::error::{NodeDbError, NodeDbResult};

use crate::engine::fts::coordinator::TextMutationPermit;
use crate::nodedb::lock_ext::LockExt;
use crate::query::search_cut::collection_is_bitemporal;
use crate::storage::engine::StorageEngine;

use super::super::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Purge the ended vector nodes, R-tree entries, and text versions of
    /// every collection that is not bitemporal at the snapshot horizon.
    pub(super) async fn purge_index_versions(&self) -> NodeDbResult<()> {
        let vector_keys = self.vector_state.node_spans.lock_or_recover().index_keys();
        let tree_keys = self.spatial.lock_or_recover().tree_keys();
        let text_collections = self.fts_state.manager.lock_or_recover().text_collections();
        let names = vector_keys
            .iter()
            .map(|key| key.collection())
            .chain(tree_keys.iter().map(|(collection, _)| collection.as_str()))
            .chain(text_collections.iter().map(String::as_str));
        let collections = self.history_keepers(names).await?;
        let horizon = self.fts_state.commits.snapshots.horizon();
        let purges = |name: &str| collections.get(name).is_some_and(|keeps| !keeps);
        let vector_purged = self.purge_vector_spans(&vector_keys, &purges, horizon);
        let mut tree_purged = 0;
        {
            let mut spatial = self.spatial.lock_or_recover();
            for (collection, field) in tree_keys.iter().filter(|(c, _)| purges(c)) {
                tree_purged += spatial.purge_versions_below(collection, field, horizon);
            }
        }
        let text_purged = self
            .fts_state
            .manager
            .lock_or_recover()
            .purge_versions_below(&|collection| purges(collection).then_some(horizon), horizon)
            .map_err(NodeDbError::from)?;
        if vector_purged > 0 || tree_purged > 0 || text_purged > 0 {
            tracing::debug!(
                vector_purged,
                tree_purged,
                text_purged,
                "index version purge"
            );
        }
        Ok(())
    }

    /// Purge the ended vector nodes of every collection that is not
    /// bitemporal at the snapshot horizon, as a flush does.
    ///
    /// Returns the number of ended node versions dropped. Their nodes stay
    /// soft-deleted until a compaction removes them.
    pub(crate) async fn purge_vector_versions(&self) -> NodeDbResult<usize> {
        let keys = self.vector_state.node_spans.lock_or_recover().index_keys();
        let collections = self
            .history_keepers(keys.iter().map(|key| key.collection()))
            .await?;
        let purges = |name: &str| collections.get(name).is_some_and(|keeps| !keeps);
        let horizon = self.fts_state.commits.snapshots.horizon();
        Ok(self.purge_vector_spans(&keys, &purges, horizon))
    }

    /// Whether each named collection keeps its history: it is bitemporal.
    async fn history_keepers<'a>(
        &self,
        names: impl Iterator<Item = &'a str>,
    ) -> NodeDbResult<HashMap<String, bool>> {
        let mut collections: HashMap<String, bool> = HashMap::new();
        for name in names {
            if !collections.contains_key(name) {
                let keeps = collection_is_bitemporal(
                    self.storage.as_ref(),
                    &self.strict,
                    &self.columnar,
                    name,
                )
                .await
                .map_err(NodeDbError::from)?;
                collections.insert(name.to_owned(), keeps);
            }
        }
        Ok(collections)
    }

    /// Purge the spans of `keys` whose collection `purges` names, below `horizon`.
    fn purge_vector_spans(
        &self,
        keys: &[crate::engine::vector::VectorIndexKey],
        purges: &dyn Fn(&str) -> bool,
        horizon: i64,
    ) -> usize {
        let mut purged = 0;
        let mut changed = Vec::new();
        {
            let mut spans = self.vector_state.node_spans.lock_or_recover();
            for key in keys.iter().filter(|k| purges(k.collection())) {
                let count = spans.purge_below(key, horizon);
                purged += count;
                if count != 0 {
                    changed.push(key.clone());
                }
            }
        }
        for key in changed {
            crate::engine::vector::durable::mark_graph_changed(&self.vector_state, &key);
        }
        purged
    }

    /// Run one maintenance pass over every columnar collection, each commit under `permit`.
    pub(super) async fn maintain_columnar(&self, permit: &TextMutationPermit) -> NodeDbResult<()> {
        for name in self.columnar.collection_names()? {
            let outcome = self
                .columnar
                .maintain_admitted(&name, Some(permit))
                .await
                .map_err(NodeDbError::from)?;
            if outcome.purged > 0 || outcome.compacted > 0 {
                tracing::debug!(
                    collection = %name,
                    flushed = outcome.flushed,
                    purged = outcome.purged,
                    compacted = outcome.compacted,
                    "columnar version purge"
                );
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::value::Value;

    use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

    /// Repeated overwrites of one key leave history the flush purges, so
    /// the stored rows stay bounded on a collection that is not bitemporal.
    #[tokio::test]
    async fn flush_purges_overwritten_versions() {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        db.execute_sql(
            "CREATE COLLECTION gauges (id BIGINT NOT NULL PRIMARY KEY, v BIGINT) \
             WITH storage = 'columnar'",
            &[],
        )
        .await
        .expect("create");

        let columnar = db.columnar_engine();
        for round in 0..5i64 {
            for v in 0..200i64 {
                db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(v)])
                    .await
                    .expect("insert");
            }
            columnar.flush_collection("gauges").await.expect("segment");
            db.flush().await.expect("flush");
            assert!(
                columnar.row_count("gauges").expect("row count") <= 1,
                "round {round}: the purge keeps only the current version, held {}",
                columnar.row_count("gauges").expect("row count")
            );
        }
        let rows = columnar.list_rows("gauges").await.expect("rows");
        assert_eq!(rows, vec![vec![Value::Integer(1), Value::Integer(199)]]);
    }

    /// Overwrites of one vector and one geometry end the old entries. The
    /// flush purges them on a plain collection and keeps them on a
    /// bitemporal one.
    #[tokio::test]
    async fn flush_bounds_vector_and_rtree_versions() {
        use crate::nodedb::lock_ext::LockExt;
        use nodedb_types::geometry::{Geometry, SridGeometry};

        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        db.execute_sql("CREATE COLLECTION kept WITH (bitemporal=true)", &[])
            .await
            .expect("create");
        for collection in ["plain", "kept"] {
            for round in 0..5 {
                let v = round as f32;
                db.vector_insert(collection, "a", &[v, 1.0], None)
                    .await
                    .expect("vector");
                let point = SridGeometry::wgs84(Geometry::point(f64::from(v), 1.0));
                db.spatial_insert(collection, "loc", "a", &point)
                    .await
                    .expect("geometry");
            }
        }
        let spans = |c: &str| {
            db.vector_state
                .node_spans
                .lock_or_recover()
                .index(&crate::engine::vector::VectorIndexKey::new(c, ""))
                .map_or(0, |s| s.len())
        };
        let ended = |c: &str| db.spatial.lock_or_recover().ended_len(c, "loc");
        assert_eq!(spans("plain"), 5);
        assert_eq!(ended("plain"), 4);

        db.flush().await.expect("flush");
        assert_eq!(spans("plain"), 0, "the purge drops every plain version");
        assert_eq!(ended("plain"), 0);
        assert_eq!(
            spans("kept"),
            5,
            "a bitemporal collection keeps its history"
        );
        assert_eq!(ended("kept"), 4);
    }

    /// A text write on a collection that is not bitemporal stamps its
    /// ordinal: a cut before it misses the new text, and a cut between two
    /// writes reads the replaced text. The flush purges the replaced text.
    /// A bitemporal collection keeps it.
    #[tokio::test]
    async fn flush_purges_the_text_a_plain_write_ended() {
        use std::collections::HashSet;
        use std::time::Duration;

        use nodedb_types::document::Document;
        use nodedb_types::text_search::TextSearchParams;

        use crate::engine::fts::manager::CutScope;
        use crate::nodedb::lock_ext::LockExt;
        use crate::runtime::system_ordinal_now;

        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        let db = NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open");
        db.execute_sql("CREATE COLLECTION kept WITH (bitemporal=true)", &[])
            .await
            .expect("create");
        let put = |collection: &'static str, body: &'static str| {
            let mut doc = Document::new("a");
            doc.set("body", Value::String(body.into()));
            db.document_put(collection, doc)
        };
        let pause = || tokio::time::sleep(Duration::from_millis(2));
        let before = system_ordinal_now();
        pause().await;
        for collection in ["plain", "kept"] {
            put(collection, "alpha").await.expect("put");
        }
        pause().await;
        let cut = system_ordinal_now();
        pause().await;
        for collection in ["plain", "kept"] {
            put(collection, "beta").await.expect("put");
        }
        let found = |collection: &str, query: &str, at: i64| -> Vec<String> {
            let allowed = HashSet::from(["a".to_owned()]);
            let params = TextSearchParams::default();
            db.fts_state
                .manager
                .lock_or_recover()
                .search_at(
                    collection,
                    "",
                    query,
                    10,
                    CutScope {
                        params: &params,
                        allowed: &allowed,
                        at,
                    },
                )
                .expect("search")
                .into_iter()
                .map(|hit| hit.doc_id)
                .collect()
        };
        for collection in ["plain", "kept"] {
            assert!(
                found(collection, "alpha", before).is_empty(),
                "{collection}: a cut before the write misses its text"
            );
            assert_eq!(found(collection, "alpha", cut), ["a"], "{collection}");
            assert!(found(collection, "beta", cut).is_empty(), "{collection}");
        }

        db.flush().await.expect("flush");
        let now = system_ordinal_now();
        assert!(
            found("plain", "alpha", cut).is_empty(),
            "the flush purges the replaced text"
        );
        assert_eq!(found("plain", "beta", now), ["a"]);
        assert_eq!(
            found("kept", "alpha", cut),
            ["a"],
            "a bitemporal collection keeps its text history"
        );
        assert_eq!(found("kept", "beta", now), ["a"]);
    }

    async fn plain_db() -> std::sync::Arc<NodeDbLite<PagedbStorageMem>> {
        let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
        NodeDbLite::open_with_config(
            storage,
            LiteConfig {
                auto_flush_ms: 0,
                sync_enabled: false,
                ..LiteConfig::default()
            },
        )
        .await
        .expect("open")
    }

    /// A capture after a write reads at or above the write's ordinal and never above the clock.
    #[tokio::test]
    async fn a_capture_after_a_write_covers_its_ordinals() {
        use nodedb_types::document::Document;

        use crate::runtime::system_ordinal_now;
        use crate::storage::engine::StorageEngine;

        let db = plain_db().await;
        let before = system_ordinal_now();
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        let mut doc = Document::new("a");
        doc.set("body", Value::String("alpha".into()));
        db.document_put("plain", doc).await.expect("put");
        let pin = db
            .storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin");
        assert!(
            pin.cut().ordinal > before,
            "{} > {before}",
            pin.cut().ordinal
        );
        assert!(pin.cut().ordinal <= system_ordinal_now());
    }

    /// An open pin holds the text purge at its ordinal. The purge runs once the pin drops.
    #[tokio::test]
    async fn a_pin_holds_the_flush_purge_of_text() {
        use std::collections::HashSet;

        use nodedb_types::document::Document;
        use nodedb_types::text_search::TextSearchParams;

        use crate::engine::fts::manager::CutScope;
        use crate::nodedb::lock_ext::LockExt;
        use crate::storage::engine::StorageEngine;

        let db = plain_db().await;
        let put = |body: &'static str| {
            let mut doc = Document::new("a");
            doc.set("body", Value::String(body.into()));
            db.document_put("plain", doc)
        };
        let found = |query: &str, at: i64| -> Vec<String> {
            let allowed = HashSet::from(["a".to_owned()]);
            let params = TextSearchParams::default();
            db.fts_state
                .manager
                .lock_or_recover()
                .search_at(
                    "plain",
                    "",
                    query,
                    10,
                    CutScope {
                        params: &params,
                        allowed: &allowed,
                        at,
                    },
                )
                .expect("search")
                .into_iter()
                .map(|hit| hit.doc_id)
                .collect()
        };
        put("alpha").await.expect("put");
        let pin = db
            .storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin");
        let at = pin.cut().ordinal;
        assert_eq!(found("alpha", at), ["a"]);
        put("beta").await.expect("put");

        db.flush().await.expect("flush");
        assert_eq!(found("alpha", at), ["a"], "the pin holds the replaced text");
        assert!(found("beta", at).is_empty());

        drop(pin);
        db.flush().await.expect("flush");
        assert!(
            found("alpha", at).is_empty(),
            "the flush purges the replaced text once the pin drops"
        );
    }

    /// An open pin holds the columnar version purge of a collection that is not bitemporal.
    #[tokio::test]
    async fn a_pin_holds_the_columnar_purge() {
        use crate::storage::engine::StorageEngine;

        let db = plain_db().await;
        db.execute_sql(
            "CREATE COLLECTION gauges (id BIGINT NOT NULL PRIMARY KEY, v BIGINT) \
             WITH storage = 'columnar'",
            &[],
        )
        .await
        .expect("create");
        let columnar = db.columnar_engine();
        db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(0)])
            .await
            .expect("insert");
        let pin = db
            .storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin");
        for v in 1..20i64 {
            db.columnar_insert("gauges", &[Value::Integer(1), Value::Integer(v)])
                .await
                .expect("insert");
        }
        columnar.flush_collection("gauges").await.expect("segment");
        db.flush().await.expect("flush");
        assert!(
            columnar.row_count("gauges").expect("row count") > 1,
            "the pin holds the versions written after it"
        );

        drop(pin);
        db.flush().await.expect("flush");
        assert!(columnar.row_count("gauges").expect("row count") <= 1);
    }

    /// An open pin holds the purge of ended vector nodes and R-tree entries.
    #[tokio::test]
    async fn a_pin_holds_the_flush_purge_of_vectors_and_rtrees() {
        use nodedb_types::geometry::{Geometry, SridGeometry};

        use crate::nodedb::lock_ext::LockExt;
        use crate::storage::engine::StorageEngine;

        let db = plain_db().await;
        let write = |round: u8| {
            let db = &db;
            async move {
                let v = f32::from(round);
                db.vector_insert("plain", "a", &[v, 1.0], None)
                    .await
                    .expect("vector");
                let point = SridGeometry::wgs84(Geometry::point(f64::from(v), 1.0));
                db.spatial_insert("plain", "loc", "a", &point)
                    .await
                    .expect("geometry");
            }
        };
        let spans = || {
            db.vector_state
                .node_spans
                .lock_or_recover()
                .index(&crate::engine::vector::VectorIndexKey::new("plain", ""))
                .map_or(0, |s| s.len())
        };
        let ended = || db.spatial.lock_or_recover().ended_len("plain", "loc");

        write(0).await;
        write(1).await;
        let pin = db
            .storage
            .begin_snapshot_read(&db.fts_state.commits.snapshots)
            .await
            .expect("pin");
        for round in 2..5 {
            write(round).await;
        }
        db.flush().await.expect("flush");
        assert!(spans() > 0, "the pin holds the vector versions it reads");
        assert!(ended() > 0, "the pin holds the R-tree entries it reads");
        assert_eq!(
            db.purge_vector_versions().await.expect("purge"),
            0,
            "a vector purge under the pin drops nothing more"
        );

        drop(pin);
        db.flush().await.expect("flush");
        assert_eq!(
            spans(),
            0,
            "the purge drops every plain version once the pin drops"
        );
        assert_eq!(ended(), 0);
    }
}
