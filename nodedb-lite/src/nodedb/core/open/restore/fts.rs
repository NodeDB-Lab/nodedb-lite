// SPDX-License-Identifier: Apache-2.0

//! Full-text search index restore.

use std::sync::Arc;

use nodedb_mem::MemoryGovernor;
use nodedb_types::error::NodeDbResult;

use crate::storage::engine::StorageEngine;

use crate::nodedb::core::types::NodeDbLite;

impl<S: StorageEngine> NodeDbLite<S> {
    /// Check every saved artifact before selecting compatible posting state.
    pub(in crate::nodedb::core::open) async fn restore_fts_indices(
        storage: &Arc<S>,
        governor: &Arc<MemoryGovernor>,
    ) -> NodeDbResult<(crate::engine::fts::FtsCollectionManager, bool)> {
        let mut mgr = crate::engine::fts::FtsCollectionManager::new(Arc::clone(governor));
        let declarations = crate::engine::fts::catalog::load_declarations(storage.as_ref()).await?;
        mgr.load_declarations(declarations.clone());
        let compatible = crate::engine::fts::checkpoint::checkpoint_compatible(
            storage.as_ref(),
            &mgr.declaration_revisions(),
        )
        .await?;
        let restored = if compatible {
            crate::engine::fts::checkpoint::restore_fts(storage.as_ref(), Arc::clone(governor))
                .await?
        } else {
            crate::engine::fts::checkpoint::restore_fts_with_mode(
                storage.as_ref(),
                Arc::clone(governor),
                false,
            )
            .await?
        };
        let mut complete = compatible && !restored.indices.is_empty() && restored.per_field_layout;
        if complete
            && let Err(error) = mgr.load_checkpoint(
                restored.indices,
                restored.id_to_surrogate,
                restored.surrogate_to_id,
                restored.next_surrogate,
            )
        {
            match error {
                crate::error::LiteError::Backpressure { detail } => {
                    tracing::warn!(
                        error = %detail,
                        "FTS checkpoint restore exceeded FTS memory budget; falling back to per-collection rebuild"
                    );
                    mgr = crate::engine::fts::FtsCollectionManager::new(Arc::clone(governor));
                    mgr.load_declarations(declarations);
                    complete = false;
                }
                other => return Err(other.into()),
            }
        }
        mgr.ensure_declaration_indices()?;
        Ok((mgr, complete))
    }

    pub(in crate::nodedb::core::open) fn mark_fts_trusted_if_clean(&self) {
        use crate::nodedb::lock_ext::LockExt;

        if !self
            .fts_state
            .manager
            .lock_or_recover()
            .has_degraded_collections()
        {
            self.fts_state.mark_checkpoint_trusted();
        }
    }
}

#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use nodedb_client::NodeDb;
    use nodedb_types::document::Document;
    use nodedb_types::text_search::TextSearchParams;
    use nodedb_types::{Namespace, Value};

    use crate::nodedb::LockExt;
    use crate::storage::engine::StorageEngine;
    use crate::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault};

    fn config() -> LiteConfig {
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: false,
            ..LiteConfig::default()
        }
    }

    async fn open(path: &std::path::Path) -> std::sync::Arc<NodeDbLite<PagedbStorageDefault>> {
        NodeDbLite::open_at_path_with_config(path, Encryption::Plaintext, config())
            .await
            .unwrap()
    }

    async fn hits(
        db: &NodeDbLite<PagedbStorageDefault>,
        collection: &str,
        term: &str,
    ) -> Vec<String> {
        db.text_search(collection, "", term, 10, TextSearchParams::default(), None)
            .await
            .unwrap()
            .into_iter()
            .map(|hit| hit.id)
            .collect()
    }

    #[tokio::test]
    async fn complete_checkpoint_replaces_strict_postings_from_durable_rows() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("strict_text.db");
        let db = open(&path).await;
        db.execute_sql(
            "CREATE COLLECTION articles (id BIGINT PRIMARY KEY, body TEXT) WITH storage = 'strict'",
            &[],
        )
        .await
        .unwrap();
        db.strict_insert(
            "articles",
            &[Value::Integer(1), Value::String("retiredtoken".into())],
        )
        .await
        .unwrap();
        db.flush().await.unwrap();
        assert_eq!(hits(&db, "articles", "retiredtoken").await, vec!["1"]);
        let live = db
            .text_search(
                "articles",
                "",
                "retiredtoken",
                10,
                TextSearchParams::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(live[0].metadata.get("id"), Some(&Value::Integer(1)));
        assert_eq!(
            live[0].metadata.get("body"),
            Some(&Value::String("retiredtoken".into()))
        );
        let strict = db.strict_engine();
        strict
            .delete(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "articles",
                &Value::Integer(1),
            )
            .await
            .unwrap();
        strict
            .insert(
                crate::engine::fts::ordinal_admission::OrdinalAdmission::for_tests(),
                "articles",
                &[Value::Integer(2), Value::String("durabletoken".into())],
            )
            .await
            .unwrap();
        db.shutdown().await;
        drop(db);

        let reopened = open(&path).await;
        assert!(hits(&reopened, "articles", "retiredtoken").await.is_empty());
        assert_eq!(hits(&reopened, "articles", "durabletoken").await, vec!["2"]);
        let durable = reopened
            .text_search(
                "articles",
                "",
                "durabletoken",
                10,
                TextSearchParams::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(durable[0].metadata.get("id"), Some(&Value::Integer(2)));
        assert_eq!(
            durable[0].metadata.get("body"),
            Some(&Value::String("durabletoken".into()))
        );
    }

    #[tokio::test]
    async fn strict_api_mutations_keep_complete_text_bindings_across_reopen() {
        use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
        use std::collections::HashMap;

        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("strict_mutations.db");
        let db = open(&path).await;
        let schema = StrictSchema::new(vec![
            ColumnDef::required("a", ColumnType::String).with_primary_key(),
            ColumnDef::required("b", ColumnType::String).with_primary_key(),
            ColumnDef::required("body", ColumnType::String),
        ])
        .unwrap();
        db.strict_engine()
            .create_collection("rows", schema)
            .await
            .unwrap();
        let text = |value: &str| Value::String(value.into());
        let first_key = Value::Array(vec![text("ab"), text("c")]);
        let second_key = Value::Array(vec![text("a"), text("bc")]);
        db.strict_insert("rows", &[text("ab"), text("c"), text("originaltoken")])
            .await
            .unwrap();
        db.strict_insert("rows", &[text("a"), text("bc"), text("retainedtoken")])
            .await
            .unwrap();
        db.strict_crdt_patch(
            "rows",
            &first_key,
            &HashMap::from([("body".into(), text("patchedtoken"))]),
        )
        .await
        .unwrap();
        assert!(hits(&db, "rows", "originaltoken").await.is_empty());
        assert_eq!(hits(&db, "rows", "patchedtoken").await, vec!["ab:c"]);
        assert!(db.strict_delete("rows", &first_key).await.unwrap());
        assert!(hits(&db, "rows", "patchedtoken").await.is_empty());
        let expected = db
            .strict_engine()
            .get("rows", &second_key)
            .await
            .unwrap()
            .unwrap();
        db.shutdown().await;
        drop(db);

        let reopened = open(&path).await;
        let rows = reopened
            .text_search(
                "rows",
                "",
                "retainedtoken",
                10,
                TextSearchParams::default(),
                None,
            )
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "a:bc");
        assert_eq!(rows[0].metadata.get("a"), expected.first());
        assert_eq!(rows[0].metadata.get("b"), expected.get(1));
        assert!(hits(&reopened, "rows", "patchedtoken").await.is_empty());
    }

    #[tokio::test]
    async fn complete_checkpoint_replaces_valid_time_postings_without_crdt_overlay() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("valid_time_text.db");
        let db = open(&path).await;
        db.execute_sql("CREATE COLLECTION articles WITH (bitemporal=true)", &[])
            .await
            .unwrap();
        let mut document = Document::new("one");
        document.set("body", Value::String("retiredtoken".into()));
        db.document_put("articles", document).await.unwrap();
        {
            use crate::nodedb::LockExt;
            db.crdt
                .lock_or_recover()
                .upsert(
                    "articles",
                    "ghost",
                    &[("body", loro::LoroValue::String("stalecrdttoken".into()))],
                )
                .unwrap();
        }
        db.flush().await.unwrap();
        crate::engine::document::history::ops::versioned_tombstone(
            db.storage.as_ref(),
            "articles",
            "one",
            i64::MAX - 2,
            None,
        )
        .await
        .unwrap();
        let body = nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(
            std::collections::HashMap::from([(
                "body".into(),
                Value::String("durabletoken".into()),
            )]),
        ))
        .unwrap();
        crate::engine::document::history::ops::versioned_put(
            db.storage.as_ref(),
            "articles",
            "two",
            &body,
            i64::MAX - 1,
            None,
            None,
        )
        .await
        .unwrap();
        db.shutdown().await;
        drop(db);

        let reopened = open(&path).await;
        assert!(hits(&reopened, "articles", "retiredtoken").await.is_empty());
        assert!(
            hits(&reopened, "articles", "stalecrdttoken")
                .await
                .is_empty()
        );
        assert_eq!(hits(&reopened, "articles", "durabletoken").await, ["two"]);
    }

    #[tokio::test]
    async fn incomplete_checkpoint_refuses_invalid_artifacts_without_rewriting_them() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("incomplete_text.db");
        let db = open(&path).await;
        let mut document = Document::new("one");
        document.set("body", Value::String("recoverabletoken".into()));
        db.document_put("articles", document).await.unwrap();
        db.flush().await.unwrap();
        crate::engine::fts::checkpoint::persist_checkpoint_incomplete(db.storage.as_ref())
            .await
            .unwrap();
        db.storage
            .put(
                Namespace::Fts,
                b"fts:_collections",
                b"unreadable postings catalog",
            )
            .await
            .unwrap();
        db.shutdown().await;
        drop(db);

        let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
            .await
            .unwrap();
        let saved = storage.scan_prefix(Namespace::Fts, b"").await.unwrap();
        let error = NodeDbLite::open_with_config(storage.clone(), config())
            .await
            .err()
            .expect("untrusted artifacts still require unambiguous identities");
        assert!(error.to_string().contains("export and rebuild"), "{error}");
        assert_eq!(
            storage.scan_prefix(Namespace::Fts, b"").await.unwrap(),
            saved
        );
    }

    #[tokio::test]
    async fn declaration_revision_rebuilds_older_automatic_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("revision_text.db");
        let db = open(&path).await;
        let mut document = Document::new("one");
        document.set("title", Value::String("selectedtoken".into()));
        document.set("body", Value::String("excludedtoken".into()));
        db.document_put("articles", document).await.unwrap();
        db.flush().await.unwrap();
        db.execute_sql("CREATE SEARCH INDEX ON articles (title)", &[])
            .await
            .unwrap();
        db.shutdown().await;
        drop(db);

        let reopened = open(&path).await;
        assert_eq!(hits(&reopened, "articles", "selectedtoken").await, ["one"]);
        assert!(
            hits(&reopened, "articles", "excludedtoken")
                .await
                .is_empty()
        );
    }

    /// Allocated and limit bytes of the FTS budget.
    fn fts_usage(db: &NodeDbLite<PagedbStorageDefault>) -> (usize, usize) {
        let entry = db
            .governor()
            .snapshot()
            .into_iter()
            .find(|entry| entry.engine == nodedb_mem::EngineId::Fts)
            .unwrap();
        (entry.allocated, entry.limit)
    }

    /// A strict collection whose text fills more than half the FTS budget
    /// reopens: open charges the rebuilt postings once, not on top of the
    /// checkpoint's.
    #[tokio::test]
    async fn strict_text_admitted_live_reopens_within_the_same_fts_budget() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("strict_budget.db");
        let db = open(&path).await;
        db.execute_sql(
            "CREATE COLLECTION runs (id BIGINT PRIMARY KEY, payload TEXT) WITH storage = 'strict'",
            &[],
        )
        .await
        .unwrap();
        let (_, limit) = fts_usage(&db);
        let mut row = 0i64;
        while fts_usage(&db).0 <= limit / 10 * 6 {
            assert!(row < 10_000, "the FTS budget never filled");
            let payload: Vec<String> = (0..64).map(|t| format!("r{row:05}t{t:03}")).collect();
            db.strict_insert(
                "runs",
                &[Value::Integer(row), Value::String(payload.join(" "))],
            )
            .await
            .unwrap();
            row += 1;
        }
        let (live, _) = fts_usage(&db);
        assert!(live < limit);
        let live_surrogates = {
            let manager = db.fts_state.manager.lock_or_recover();
            let (_, ids, next) = manager.checkpoint_data();
            (ids.clone(), next)
        };
        db.flush().await.unwrap();
        db.shutdown().await;
        drop(db);

        let reopened = NodeDbLite::open_at_path_with_config(&path, Encryption::Plaintext, config())
            .await
            .expect("a store that accepted every write must reopen");
        let (restored, _) = fts_usage(&reopened);
        {
            let manager = reopened.fts_state.manager.lock_or_recover();
            let (_, ids, next) = manager.checkpoint_data();
            assert_eq!((ids, next), (&live_surrogates.0, live_surrogates.1));
        }
        assert!(
            restored <= live,
            "open charged {restored} bytes, live admitted {live}"
        );
        assert_eq!(hits(&reopened, "runs", "r00000t000").await.len(), 1);
    }
}
