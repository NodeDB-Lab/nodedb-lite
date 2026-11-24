// SPDX-License-Identifier: Apache-2.0

use super::*;

#[tokio::test]
async fn physical_row_rls_refuses_before_row_history_and_delta_changes() {
    let engine = crate::query::engine::test_engine().await;
    engine
        .execute_sql("CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)")
        .await
        .expect("collection");
    write(
        &engine,
        Route::Direct,
        "d1",
        Some((r#"{"v":"original"}"#, false)),
    )
    .await
    .expect("seed");
    let before = engine.crdt.lock().expect("crdt").read("docs", "d1");
    let pending = engine.crdt.lock().expect("crdt").pending_deltas().len();
    let history = versions(&engine).await;
    let returning = Some(ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    });
    for op in [
        CrdtOp::DocUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".into(),
            fields: fields_body(r#"{"v":"changed"}"#),
            surrogate: Surrogate(1),
            partial: false,
            verb: CrdtWriteVerb::Upsert,
            valid_time: Default::default(),
            returning: returning.clone(),
            rls_filters: vec![1],
        },
        CrdtOp::DocDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
            document_id: "d1".into(),
            surrogate: Some(Surrogate(1)),
            returning,
            rls_filters: vec![1],
        },
    ] {
        let error = match LiteDataPlaneVisitor::new(&engine).crdt(&op) {
            Err(error) => error,
            Ok(_) => panic!("physical row write accepts an unsupported RLS program"),
        };
        assert!(matches!(error, LiteError::Unsupported { .. }), "{error}");
        assert!(error.to_string().contains("row-level security"), "{error}");
        assert_eq!(engine.crdt.lock().expect("crdt").read("docs", "d1"), before);
        assert_eq!(
            engine.crdt.lock().expect("crdt").pending_deltas().len(),
            pending
        );
        assert_eq!(versions(&engine).await, history);
    }
}

/// A physical CRDT row write that names only the end of validity keeps the
/// row's start. The new version and the outbound delta take the result.
#[tokio::test]
async fn physical_row_write_naming_a_valid_time_closes_the_interval() {
    let engine = crate::query::engine::test_engine().await;
    engine
        .execute_sql("CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)")
        .await
        .expect("collection");
    write(
        &engine,
        Route::Direct,
        "d1",
        Some((r#"{"v":"original"}"#, false)),
    )
    .await
    .expect("seed");
    let pending = engine.crdt.lock().expect("crdt").pending_deltas().len();
    let history = versions(&engine).await.len();
    let op = CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "docs"),
        document_id: "d1".into(),
        fields: fields_body(r#"{"v":"changed"}"#),
        surrogate: Surrogate(1),
        partial: false,
        verb: CrdtWriteVerb::Upsert,
        valid_time: nodedb_physical::physical_plan::ValidTimeChange {
            from_ms: None,
            until_ms: Some(300),
        },
        returning: None,
        rls_filters: Vec::new(),
    };
    LiteDataPlaneVisitor::new(&engine)
        .crdt(&op)
        .expect("dispatch")
        .await
        .expect("a CRDT row write takes a valid time");
    let current = crate::engine::document::history::ops::versioned_get_current(
        &*engine.storage,
        "docs",
        "d1",
    )
    .await
    .expect("current read")
    .expect("current version");
    assert_eq!(
        (current.valid_from_ms, current.valid_until_ms),
        (i64::MIN, 300)
    );
    assert_eq!(versions(&engine).await.len(), history + 1);
    let crdt = engine.crdt.lock().expect("crdt");
    let deltas = crdt.pending_deltas();
    assert_eq!(deltas.len(), pending + 1);
    let delta = deltas.last().expect("the write's delta");
    assert_eq!(
        (delta.valid_from_ms, delta.valid_until_ms),
        (Some(i64::MIN), Some(300))
    );
}

#[cfg(not(target_arch = "wasm32"))]
struct PrivateDocumentGate;

#[cfg(not(target_arch = "wasm32"))]
impl crate::SyncGate for PrivateDocumentGate {
    fn should_sync(&self, _collection: &str, fields: &HashMap<String, Value>) -> bool {
        !matches!(fields.get("private"), Some(Value::Bool(true)))
    }
}

#[cfg(not(target_arch = "wasm32"))]
fn text_document(id: &str, body: &str, private: bool) -> nodedb_types::document::Document {
    let mut document = nodedb_types::document::Document::new(id);
    document.set("body", Value::String(body.into()));
    document.set("private", Value::Bool(private));
    document
}

#[cfg(not(target_arch = "wasm32"))]
async fn text_outbound_snapshot<S: StorageEngine>(db: &NodeDbLite<S>) -> [Vec<KvPair>; 4] {
    let storage = &db.query_engine.storage;
    let queue = db.fts_outbound.as_ref().expect("sync text queue");
    let indexes = queue
        .drain_indexes(100)
        .await
        .expect("index drain")
        .into_iter()
        .map(|(key, entry)| (key, zerompk::to_msgpack_vec(&entry).expect("index payload")))
        .collect();
    let deletes = queue
        .drain_deletes(100)
        .await
        .expect("delete drain")
        .into_iter()
        .map(|(key, entry)| {
            (
                key,
                zerompk::to_msgpack_vec(&entry).expect("delete payload"),
            )
        })
        .collect();
    [
        storage
            .scan_prefix(Namespace::FtsIndexPending, b"")
            .await
            .expect("stored indexes"),
        storage
            .scan_prefix(Namespace::FtsDeletePending, b"")
            .await
            .expect("stored deletes"),
        indexes,
        deletes,
    ]
}

#[cfg(not(target_arch = "wasm32"))]
async fn open_sync_database(
    directory: &std::path::Path,
) -> Arc<NodeDbLite<crate::PagedbStorageDefault>> {
    let storage = crate::PagedbStorageDefault::open(directory, crate::Encryption::Plaintext)
        .await
        .expect("storage");
    let db = NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("sync database");
    db.set_sync_gate(Arc::new(PrivateDocumentGate));
    db
}

#[cfg(not(target_arch = "wasm32"))]
#[tokio::test]
async fn local_only_document_puts_and_deletes_keep_text_search_private_and_public_entries_queued() {
    for valid_time in [false, true] {
        let directory = tempfile::tempdir().expect("directory");
        let db = open_sync_database(directory.path()).await;
        db.execute_sql("CREATE COLLECTION docs WITH (bitemporal=true)", &[])
            .await
            .expect("collection");
        db.document_put("docs", text_document("public-kept", "publicterm", false))
            .await
            .expect("public put");
        db.document_put_with_valid_time(
            "docs",
            text_document("public-deleted", "publicdeletedterm", false),
            Some(0),
            Some(i64::MAX),
        )
        .await
        .expect("public valid-time put");
        db.document_delete("docs", "public-deleted")
            .await
            .expect("public delete");
        let public_crdt = super::commit::pending(&db);
        assert_eq!(public_crdt.len(), 3);
        let public_text = text_outbound_snapshot(&db).await;
        for entries in &public_text {
            assert!(!entries.is_empty(), "public text queue control");
        }
        let indexes = db
            .fts_outbound
            .as_ref()
            .expect("text queue")
            .drain_indexes(100)
            .await
            .expect("index controls");
        assert!(
            indexes
                .iter()
                .any(|(_, entry)| entry.doc_id == "public-kept")
        );
        assert!(
            indexes
                .iter()
                .any(|(_, entry)| entry.doc_id == "public-deleted")
        );
        let deletes = db
            .fts_outbound
            .as_ref()
            .expect("text queue")
            .drain_deletes(100)
            .await
            .expect("delete controls");
        assert!(
            deletes
                .iter()
                .any(|(_, entry)| entry.doc_id == "public-deleted")
        );
        let private = text_document("private", "privateterm", true);
        if valid_time {
            db.document_put_with_valid_time("docs", private, Some(0), Some(i64::MAX))
                .await
                .expect("private valid-time put");
        } else {
            db.document_put("docs", private).await.expect("private put");
        }
        let hits = db
            .text_search(
                "docs",
                "body",
                "privateterm",
                10,
                nodedb_types::text_search::TextSearchParams::default(),
                None,
            )
            .await
            .expect("private local text search");
        assert_eq!(
            hits.iter().map(|hit| hit.id.as_str()).collect::<Vec<_>>(),
            ["private"]
        );
        assert!(
            db.pending_crdt_deltas()
                .expect("pending")
                .iter()
                .all(|delta| delta.document_id != "private")
        );
        assert_eq!(super::commit::pending(&db), public_crdt);
        assert_eq!(text_outbound_snapshot(&db).await, public_text);
        db.document_delete("docs", "private")
            .await
            .expect("private delete");
        assert!(
            db.text_search(
                "docs",
                "body",
                "privateterm",
                10,
                nodedb_types::text_search::TextSearchParams::default(),
                None
            )
            .await
            .expect("deleted private local text")
            .is_empty()
        );
        assert!(
            db.document_get("docs", "private")
                .await
                .expect("private source")
                .is_none()
        );
        assert_eq!(super::commit::pending(&db), public_crdt);
        assert_eq!(text_outbound_snapshot(&db).await, public_text);
        let public_hits = db
            .text_search(
                "docs",
                "body",
                "publicterm",
                10,
                nodedb_types::text_search::TextSearchParams::default(),
                None,
            )
            .await
            .expect("public local text remains");
        assert_eq!(
            public_hits
                .iter()
                .map(|hit| hit.id.as_str())
                .collect::<Vec<_>>(),
            ["public-kept"]
        );
        db.shutdown().await;
        drop(db);
        let db = open_sync_database(directory.path()).await;
        assert_eq!(super::commit::pending(&db), public_crdt);
        assert_eq!(text_outbound_snapshot(&db).await, public_text);
        assert!(
            db.document_get("docs", "private")
                .await
                .expect("reopened private source")
                .is_none()
        );
        db.shutdown().await;
    }
}
