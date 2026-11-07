// SPDX-License-Identifier: Apache-2.0

//! SQL writes to a bitemporal schemaless collection keep its history, and
//! SQL reads at a system-time cut return the version of that cut.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use nodedb_client::NodeDb;
use nodedb_lite::{LiteConfig, LiteError, NodeDbLite, PagedbStorageMem, StorageEngine, WriteOp};
use nodedb_types::Namespace;
use nodedb_types::document::Document;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;
use std::sync::atomic::{AtomicU8, Ordering};

async fn open() -> Arc<NodeDbLite<PagedbStorageMem>> {
    let storage = PagedbStorageMem::open_in_memory().await.expect("storage");
    NodeDbLite::open(storage).await.expect("open")
}

async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// A wall-clock millisecond strictly between the writes before and after
/// this call.
async fn cut() -> i64 {
    tokio::time::sleep(Duration::from_millis(3)).await;
    let ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock after epoch")
        .as_millis() as i64;
    tokio::time::sleep(Duration::from_millis(3)).await;
    ms
}

fn column<'r>(result: &'r QueryResult, name: &str) -> Vec<&'r Value> {
    let index = result
        .columns
        .iter()
        .position(|c| c == name)
        .unwrap_or_else(|| panic!("no column '{name}' in {:?}", result.columns));
    result.rows.iter().map(|row| &row[index]).collect()
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

/// `docs` with `d1` inserted, updated and deleted by SQL, and the cut after
/// each write.
async fn history_db() -> (Arc<NodeDbLite<PagedbStorageMem>>, [i64; 3]) {
    let db = open().await;
    sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
    sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'one')").await;
    let inserted = cut().await;
    sql(&db, "UPDATE docs SET v = 'two' WHERE id = 'd1'").await;
    let updated = cut().await;
    sql(&db, "DELETE FROM docs WHERE id = 'd1'").await;
    let deleted = cut().await;
    (db, [inserted, updated, deleted])
}

#[tokio::test]
async fn an_as_of_read_returns_the_version_each_sql_write_left() {
    let (db, [inserted, updated, deleted]) = history_db().await;
    let at = |ms: i64| format!("SELECT id, v FROM docs AS OF SYSTEM TIME {ms}");

    let r = sql(&db, &at(inserted)).await;
    assert_eq!(column(&r, "v"), vec![&text("one")]);
    let r = sql(&db, &at(updated)).await;
    assert_eq!(column(&r, "v"), vec![&text("two")]);
    let r = sql(&db, &at(deleted)).await;
    assert!(r.rows.is_empty(), "the delete ends the document: {r:?}");
    let r = sql(&db, "SELECT id, v FROM docs").await;
    assert!(r.rows.is_empty(), "the current read sees the delete: {r:?}");
}

#[tokio::test]
async fn an_all_versions_read_returns_every_sql_version_with_its_system_time() {
    let (db, [inserted, updated, deleted]) = history_db().await;
    let r = sql(&db, "SELECT v, _ts_system FROM docs AS OF SYSTEM TIME NULL").await;
    // The delete repeats the version it ends.
    assert_eq!(
        column(&r, "v"),
        vec![&text("one"), &text("two"), &text("two")]
    );
    let times: Vec<i64> = column(&r, "_ts_system")
        .into_iter()
        .map(|v| match v {
            Value::Integer(ms) => *ms,
            other => panic!("_ts_system is not an integer: {other:?}"),
        })
        .collect();
    assert!(times[0] < inserted, "{times:?}");
    assert!(inserted < times[1] && times[1] < updated, "{times:?}");
    assert!(updated < times[2] && times[2] < deleted, "{times:?}");
}

#[tokio::test]
async fn insert_select_copies_the_source_at_its_cut() {
    let (db, [inserted, _, _]) = history_db().await;
    sql(&db, "CREATE COLLECTION copied").await;
    let r = sql(
        &db,
        &format!("INSERT INTO copied (id, v) SELECT id, v FROM docs AS OF SYSTEM TIME {inserted}"),
    )
    .await;
    assert_eq!(r.rows_affected, 1);
    let r = sql(&db, "SELECT id, v FROM copied").await;
    assert_eq!(column(&r, "id"), vec![&text("d1")]);
    assert_eq!(column(&r, "v"), vec![&text("one")]);
}

#[tokio::test]
async fn an_as_of_read_of_a_plain_collection_is_unsupported() {
    let db = open().await;
    sql(&db, "CREATE COLLECTION plain").await;
    sql(&db, "INSERT INTO plain (id, v) VALUES ('p1', 'one')").await;
    let err = db
        .execute_sql("SELECT id FROM plain AS OF SYSTEM TIME 1", &[])
        .await
        .expect_err("a plain collection keeps no history");
    assert!(err.to_string().contains("not bitemporal"), "{err}");
}

#[tokio::test]
async fn an_api_delete_excludes_sql_updates_and_permits_reinsertion() {
    let db = open().await;
    sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
    let mut doc = Document::new("d1");
    doc.set("v", text("original"));
    db.document_put("docs", doc).await.expect("put");
    db.document_delete("docs", "d1").await.expect("delete");
    let deleted = cut().await;
    for query in [
        "UPDATE docs SET v = 'point' WHERE id = 'd1'",
        "UPDATE docs SET v = 'bulk'",
    ] {
        assert_eq!(sql(&db, query).await.rows_affected, 0);
    }
    assert!(db.document_get("docs", "d1").await.expect("get").is_none());
    assert!(sql(&db, "SELECT id FROM docs").await.rows.is_empty());
    assert_eq!(
        sql(&db, "INSERT INTO docs (id, v) VALUES ('d1', 'new')")
            .await
            .rows_affected,
        1
    );
    assert_eq!(
        column(&sql(&db, "SELECT v FROM docs").await, "v"),
        vec![&text("new")]
    );
    assert!(
        sql(
            &db,
            &format!("SELECT id FROM docs AS OF SYSTEM TIME {deleted}")
        )
        .await
        .rows
        .is_empty()
    );
}

struct HistoryFaultStorage {
    inner: PagedbStorageMem,
    mode: Arc<AtomicU8>,
}

#[async_trait]
impl StorageEngine for HistoryFaultStorage {
    async fn get(&self, ns: Namespace, key: &[u8]) -> Result<Option<Vec<u8>>, LiteError> {
        self.inner.get(ns, key).await
    }
    async fn put(&self, ns: Namespace, key: &[u8], value: &[u8]) -> Result<(), LiteError> {
        self.inner.put(ns, key, value).await
    }
    async fn delete(&self, ns: Namespace, key: &[u8]) -> Result<(), LiteError> {
        self.inner.delete(ns, key).await
    }
    async fn scan_prefix(
        &self,
        ns: Namespace,
        prefix: &[u8],
    ) -> Result<Vec<nodedb_lite::storage::engine::KvPair>, LiteError> {
        self.inner.scan_prefix(ns, prefix).await
    }
    async fn scan_range(
        &self,
        ns: Namespace,
        start: &[u8],
        limit: usize,
    ) -> Result<Vec<nodedb_lite::storage::engine::KvPair>, LiteError> {
        self.inner.scan_range(ns, start, limit).await
    }
    async fn scan_range_bounded(
        &self,
        ns: Namespace,
        start: Option<&[u8]>,
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<nodedb_lite::storage::engine::KvPair>, LiteError> {
        self.inner.scan_range_bounded(ns, start, end, limit).await
    }
    async fn batch_write(&self, ops: &[WriteOp]) -> Result<(), LiteError> {
        if ops.iter().any(|op| {
            matches!(
                op,
                WriteOp::Put {
                    ns: Namespace::DocumentHistory,
                    ..
                }
            )
        }) {
            match self.mode.load(Ordering::SeqCst) {
                1 => {
                    return Err(LiteError::Storage {
                        detail: "injected document history write error".into(),
                    });
                }
                2 => std::future::pending::<()>().await,
                _ => {}
            }
        }
        self.inner.batch_write(ops).await
    }
    async fn count(&self, ns: Namespace) -> Result<u64, LiteError> {
        self.inner.count(ns).await
    }
}

async fn fault_db() -> (Arc<NodeDbLite<HistoryFaultStorage>>, Arc<AtomicU8>) {
    let mode = Arc::new(AtomicU8::new(0));
    let storage = HistoryFaultStorage {
        inner: PagedbStorageMem::open_in_memory().await.expect("storage"),
        mode: mode.clone(),
    };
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
    sql(&db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
    sql(
        &db,
        "INSERT INTO docs (id, v, kept) VALUES ('d1', 'original', 'retained')",
    )
    .await;
    (db, mode)
}

async fn assert_restored(db: &NodeDbLite<HistoryFaultStorage>) {
    let result = sql(db, "SELECT v, kept FROM docs").await;
    assert_eq!(column(&result, "v"), vec![&text("original")]);
    assert_eq!(column(&result, "kept"), vec![&text("retained")]);
    let doc = db
        .document_get("docs", "d1")
        .await
        .expect("history get")
        .expect("original");
    assert_eq!(doc.fields.get("v"), Some(&text("original")));
    let mut peer = nodedb_lite::engine::crdt::CrdtEngine::new(987).expect("peer");
    for delta in db.pending_crdt_deltas().expect("deltas") {
        peer.import_remote(&delta.collection, &delta.delta_bytes)
            .expect("replay");
    }
    let loro::LoroValue::Map(original) = peer.read("docs", "d1").expect("peer row") else {
        panic!("peer row excludes its field map");
    };
    assert_eq!(
        original.get("v"),
        Some(&loro::LoroValue::String("original".into()))
    );
    assert!(!peer.exists("docs", "fresh"));
}

#[tokio::test]
async fn a_history_storage_error_restores_current_rows_and_outbound_state() {
    let (db, mode) = fault_db().await;
    for query in [
        "INSERT INTO docs (id, v) VALUES ('fresh', 'new')",
        "UPDATE docs SET v = 'changed' WHERE id = 'd1'",
        "DELETE FROM docs WHERE id = 'd1'",
        "TRUNCATE docs",
    ] {
        mode.store(1, Ordering::SeqCst);
        let error = db.execute_sql(query, &[]).await.expect_err("history error");
        assert!(
            error
                .to_string()
                .contains("injected document history write error"),
            "{error}"
        );
        mode.store(0, Ordering::SeqCst);
        assert_restored(&db).await;
    }
}

#[tokio::test]
async fn a_cancelled_history_write_restores_rows_before_the_next_writer() {
    let (db, mode) = fault_db().await;
    mode.store(2, Ordering::SeqCst);
    let mut write = Box::pin(db.execute_sql("UPDATE docs SET v = 'changed' WHERE id = 'd1'", &[]));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut write)
            .await
            .is_err()
    );
    let mut next =
        Box::pin(db.execute_sql("INSERT INTO docs (id, v) VALUES ('fresh', 'next')", &[]));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut next)
            .await
            .is_err()
    );
    drop(write);
    mode.store(0, Ordering::SeqCst);
    assert_restored(&db).await;
    next.await.expect("next writer");
    assert!(
        db.document_get("docs", "fresh")
            .await
            .expect("get")
            .is_some()
    );
}

#[tokio::test]
async fn an_api_delete_history_error_restores_current_rows_and_outbound_state() {
    let (db, mode) = fault_db().await;
    mode.store(1, Ordering::SeqCst);
    let error = db
        .document_delete("docs", "d1")
        .await
        .expect_err("history error");
    assert!(
        error
            .to_string()
            .contains("injected document history write error"),
        "{error}"
    );
    mode.store(0, Ordering::SeqCst);
    assert_restored(&db).await;
}

#[tokio::test]
async fn a_cancelled_api_delete_restores_current_rows_and_outbound_state() {
    let (db, mode) = fault_db().await;
    mode.store(2, Ordering::SeqCst);
    let mut deletion = Box::pin(db.document_delete("docs", "d1"));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut deletion)
            .await
            .is_err()
    );
    drop(deletion);
    mode.store(0, Ordering::SeqCst);
    assert_restored(&db).await;
}

struct LocalOnlyGate;

impl nodedb_lite::SyncGate for LocalOnlyGate {
    fn should_sync(
        &self,
        _collection: &str,
        _fields: &std::collections::HashMap<String, Value>,
    ) -> bool {
        false
    }
}

#[tokio::test]
async fn a_local_only_delete_keeps_original_and_compensating_deltas_private() {
    let (db, mode) = fault_db().await;
    db.set_sync_gate(Arc::new(LocalOnlyGate));
    let mut private = Document::new("private");
    private.set("secret", text("local payload"));
    db.document_put("docs", private).await.expect("private put");
    let pending_before: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.document_id, delta.delta_bytes))
        .collect();
    assert!(!pending_before.iter().any(|(_, id, _)| id == "private"));

    mode.store(1, Ordering::SeqCst);
    db.document_delete("docs", "private")
        .await
        .expect_err("history error");
    mode.store(0, Ordering::SeqCst);
    let restored = db
        .document_get("docs", "private")
        .await
        .expect("get")
        .expect("private row");
    assert_eq!(restored.fields.get("secret"), Some(&text("local payload")));
    let pending_after: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.document_id, delta.delta_bytes))
        .collect();
    assert_eq!(pending_after, pending_before);

    mode.store(2, Ordering::SeqCst);
    let mut deletion = Box::pin(db.document_delete("docs", "private"));
    assert!(
        tokio::time::timeout(Duration::from_millis(20), &mut deletion)
            .await
            .is_err()
    );
    let pending_during: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.document_id, delta.delta_bytes))
        .collect();
    assert_eq!(pending_during, pending_before);
    drop(deletion);
    mode.store(0, Ordering::SeqCst);
    let restored = db
        .document_get("docs", "private")
        .await
        .expect("get")
        .expect("private row");
    assert_eq!(restored.fields.get("secret"), Some(&text("local payload")));
    let pending_after: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.document_id, delta.delta_bytes))
        .collect();
    assert_eq!(pending_after, pending_before);

    db.document_delete("docs", "private").await.expect("delete");
    let pending_after: Vec<_> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .map(|delta| (delta.mutation_id, delta.document_id, delta.delta_bytes))
        .collect();
    assert_eq!(pending_after, pending_before);
}
