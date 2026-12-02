// SPDX-License-Identifier: Apache-2.0

//! Open modes: `OpenMode::OpenExisting` and read-only opens.
//!
//! An existing-store open of a missing path creates nothing. A read-only open
//! leaves every byte of the store and its salt sidecar as it was, refuses every
//! write with `ReadOnly`, and runs beside a live writer in the same process.

#![cfg(not(target_arch = "wasm32"))]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use nodedb_client::{NodeDb, NodeDbGraph};
use nodedb_lite::{
    Encryption, LiteConfig, LiteError, NodeDbLite, OpenMode, PagedbStorageDefault, StoreAccess,
};
use nodedb_types::error::{ErrorCode, NodeDbError};
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::{Document, NodeId, Value};

type Database = NodeDbLite<PagedbStorageDefault>;

fn config(sync_enabled: bool) -> LiteConfig {
    LiteConfig {
        auto_flush_ms: 0,
        auto_compact_ms: 0,
        sync_enabled,
        ..LiteConfig::default()
    }
}

fn passphrase() -> Encryption {
    Encryption::Passphrase {
        passphrase: "open-modes".into(),
        m_cost: 8,
        t_cost: 1,
        p_cost: 1,
    }
}

/// The reader table, where a read-only open records the commit it reads.
/// Its writer reuses no page that commit can reach.
const READER_TABLE: &str = ".readers/table";

/// Every file and directory under `root`, with each file's bytes.
///
/// The reader table is listed without its bytes. A read-only open writes its
/// slot record there and leaves the record after it closes.
fn snapshot(root: &Path) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
    let mut entries = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).expect("read dir") {
            let path = entry.expect("dir entry").path();
            if path.is_dir() {
                entries.insert(path.clone(), None);
                pending.push(path);
            } else if path.ends_with(READER_TABLE) {
                entries.insert(path, Some(Vec::new()));
            } else {
                let bytes = std::fs::read(&path).expect("read file");
                entries.insert(path, Some(bytes));
            }
        }
    }
    entries
}

fn is_read_only(error: &NodeDbError) -> bool {
    error.code() == ErrorCode::MIRROR_READ_ONLY
}

fn text_doc(id: &str, body: &str) -> Document {
    let mut document = Document::new(id);
    document.set("body", Value::String(body.to_owned()));
    document
}

/// Write one row to every engine the read-only test reads.
async fn seed(db: &Database) {
    db.document_put("notes", text_doc("n1", "readonly marker text"))
        .await
        .expect("document");
    db.execute_sql(
        "CREATE COLLECTION customers (id BIGINT NOT NULL PRIMARY KEY, name TEXT NOT NULL) \
         WITH storage = 'strict'",
        &[],
    )
    .await
    .expect("create strict");
    db.strict_insert(
        "customers",
        &[Value::Integer(1), Value::String("Alice".into())],
    )
    .await
    .expect("strict row");
    db.kv_put("settings", "theme", b"dark").await.expect("kv");
    db.vector_insert("vectors", "v1", &[1.0, 0.0], None)
        .await
        .expect("vector");
    db.flush().await.expect("flush");
}

/// Read every engine `seed` wrote.
async fn check_reads(db: &Database) {
    let note = db
        .document_get("notes", "n1")
        .await
        .expect("document get")
        .expect("document present");
    assert_eq!(note.get_str("body"), Some("readonly marker text"));

    let row = db
        .strict_engine()
        .get("customers", &Value::Integer(1))
        .await
        .expect("strict get");
    assert_eq!(
        row,
        Some(vec![Value::Integer(1), Value::String("Alice".into())])
    );

    assert_eq!(
        db.kv_get("settings", "theme").await.expect("kv get"),
        Some(b"dark".to_vec())
    );

    let vectors = db
        .vector_search("vectors", &[1.0, 0.0], 1, None, None)
        .await
        .expect("vector search");
    assert_eq!(vectors[0].id, "v1");

    let text = db
        .text_search(
            "notes",
            "body",
            "marker",
            1,
            TextSearchParams::default(),
            None,
        )
        .await
        .expect("text search");
    assert_eq!(text[0].id, "n1");

    let sql = db
        .execute_sql("SELECT name FROM customers WHERE id = 1", &[])
        .await
        .expect("sql select");
    assert_eq!(sql.rows, vec![vec![Value::String("Alice".into())]]);
}

async fn written_store(path: &Path, encryption: Encryption, sync_enabled: bool) {
    let db = Database::open_at_path_with_config(path, encryption, config(sync_enabled))
        .await
        .expect("writable open");
    seed(&db).await;
    db.shutdown().await;
    drop(db);
}

async fn read_only(path: &Path, encryption: Encryption, sync_enabled: bool) -> Arc<Database> {
    Database::open_read_only(path, encryption, config(sync_enabled))
        .await
        .expect("read-only open")
}

#[tokio::test]
async fn open_existing_and_read_only_on_a_missing_path_create_nothing() {
    for encryption in [Encryption::Plaintext, passphrase()] {
        let parent = tempfile::tempdir().expect("tempdir");
        let path = parent.path().join("missing.ndb");

        let existing = Database::open_existing_at_path(&path, encryption.clone(), config(false))
            .await
            .err()
            .expect("open existing refuses a missing store");
        assert_eq!(existing.code(), ErrorCode::DATABASE_NOT_FOUND, "{existing}");
        assert!(existing.to_string().contains("missing.ndb"), "{existing}");

        let read_only = Database::open_read_only(&path, encryption.clone(), config(false))
            .await
            .err()
            .expect("read-only open refuses a missing store");
        assert_eq!(
            read_only.code(),
            ErrorCode::DATABASE_NOT_FOUND,
            "{read_only}"
        );

        let storage = PagedbStorageDefault::open_with_mode(
            &path,
            encryption,
            nodedb_lite::CorruptionPolicy::FailClosed,
            false,
            OpenMode::OpenExisting,
        )
        .await
        .err()
        .expect("storage refuses a missing store");
        assert!(
            matches!(storage, LiteError::StoreNotFound { .. }),
            "{storage:?}"
        );

        assert!(!path.exists(), "no store directory");
        assert!(
            snapshot(parent.path()).is_empty(),
            "no file, directory or salt sidecar"
        );
    }
}

#[tokio::test]
async fn open_existing_reopens_a_store_for_writes() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    written_store(&path, passphrase(), false).await;

    let db = Database::open_existing_at_path(&path, passphrase(), config(false))
        .await
        .expect("open existing");
    assert_eq!(db.access(), StoreAccess::ReadWrite);
    check_reads(&db).await;
    db.kv_put("settings", "after", b"written")
        .await
        .expect("write");
    db.flush().await.expect("flush");
    db.shutdown().await;
}

#[tokio::test]
async fn read_only_open_reads_every_engine_and_leaves_the_store_byte_identical() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    written_store(&path, passphrase(), false).await;
    let before = snapshot(parent.path());

    let db = read_only(&path, passphrase(), false).await;
    assert_eq!(db.access(), StoreAccess::ReadOnly);
    check_reads(&db).await;
    db.shutdown().await;
    drop(db);

    assert_eq!(
        snapshot(parent.path()),
        before,
        "a read-only open changes no byte and adds no file"
    );
}

#[tokio::test]
async fn every_write_on_a_read_only_database_returns_read_only() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    written_store(&path, Encryption::Plaintext, false).await;
    let before = snapshot(parent.path());
    let db = read_only(&path, Encryption::Plaintext, false).await;

    let refusals: Vec<(&str, NodeDbError)> = vec![
        (
            "document_put",
            db.document_put("notes", text_doc("n2", "refused"))
                .await
                .expect_err("document_put"),
        ),
        (
            "document_delete",
            db.document_delete("notes", "n1")
                .await
                .expect_err("document_delete"),
        ),
        (
            "strict_insert",
            db.strict_insert(
                "customers",
                &[Value::Integer(2), Value::String("Bob".into())],
            )
            .await
            .expect_err("strict_insert"),
        ),
        (
            "kv_put",
            db.kv_put("settings", "theme", b"light")
                .await
                .expect_err("kv_put"),
        ),
        (
            "kv_delete",
            db.kv_delete("settings", "theme")
                .await
                .expect_err("kv_delete"),
        ),
        (
            "vector_insert",
            db.vector_insert("vectors", "v2", &[0.0, 1.0], None)
                .await
                .expect_err("vector_insert"),
        ),
        (
            "graph_insert_edge",
            db.graph_insert_edge(
                "links",
                &NodeId::try_new("a").expect("node"),
                &NodeId::try_new("b").expect("node"),
                "LINK",
                None,
            )
            .await
            .expect_err("graph_insert_edge"),
        ),
        (
            "sql insert",
            db.execute_sql("INSERT INTO customers (id, name) VALUES (3, 'Carol')", &[])
                .await
                .expect_err("sql insert"),
        ),
        (
            "sql document insert",
            db.execute_sql("INSERT INTO notes (id, body) VALUES ('n3', 'refused')", &[])
                .await
                .expect_err("sql document insert"),
        ),
        (
            "sql create",
            db.execute_sql("CREATE COLLECTION fresh", &[])
                .await
                .expect_err("sql create"),
        ),
        (
            "sql drop",
            db.execute_sql("DROP COLLECTION notes", &[])
                .await
                .expect_err("sql drop"),
        ),
        ("flush", db.flush().await.expect_err("flush")),
        ("compact", db.compact().await.expect_err("compact")),
        (
            "sparse_insert",
            db.sparse_insert("notes", "terms", "n1", &[(1, 1.0)])
                .await
                .expect_err("sparse_insert"),
        ),
        (
            "sparse_delete",
            db.sparse_delete("notes", "terms", "n1")
                .await
                .expect_err("sparse_delete"),
        ),
        (
            "snapshot_to",
            db.snapshot_to(parent.path().join("snapshot"))
                .await
                .expect_err("snapshot_to"),
        ),
    ];
    for (operation, error) in &refusals {
        assert!(is_read_only(error), "{operation} returned {error}");
    }

    // The storage handle writes directly. The storage itself refuses, so
    // the write fails typed as read-only.
    let direct = nodedb_lite::storage::engine::StorageEngine::put(
        db.storage(),
        nodedb_types::Namespace::Strict,
        b"customers:direct",
        b"row",
    )
    .await
    .expect_err("direct storage write");
    assert!(matches!(direct, LiteError::ReadOnly { .. }), "{direct:?}");

    #[cfg(feature = "sync")]
    {
        let sync = db
            .start_sync(nodedb_lite::sync::SyncConfig::new(
                "ws://127.0.0.1:9",
                "token",
            ))
            .err()
            .expect("start_sync");
        assert!(is_read_only(&sync), "start_sync returned {sync}");
    }

    // Every refusal left the data as it was.
    check_reads(&db).await;
    assert!(
        db.document_get("notes", "n2")
            .await
            .expect("document get")
            .is_none()
    );
    db.shutdown().await;
    drop(db);
    assert_eq!(snapshot(parent.path()), before);
}

/// A refused write reports `MIRROR_READ_ONLY` (SQLSTATE `25006`), not the
/// storage class, and a read of a missing document is still not an error.
#[tokio::test]
async fn a_read_only_write_has_its_own_error_code() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    written_store(&path, Encryption::Plaintext, false).await;
    let db = read_only(&path, Encryption::Plaintext, false).await;

    let put = db
        .document_put("notes", text_doc("n2", "refused"))
        .await
        .expect_err("document_put");
    assert_eq!(put.code(), ErrorCode::MIRROR_READ_ONLY, "{put}");
    assert_ne!(put.code(), ErrorCode::STORAGE, "{put}");

    let strict = db
        .strict_insert(
            "customers",
            &[Value::Integer(3), Value::String("Cy".into())],
        )
        .await
        .expect_err("strict_insert");
    assert_eq!(strict.code(), ErrorCode::MIRROR_READ_ONLY, "{strict}");

    assert!(
        db.document_get("absent", "n1")
            .await
            .expect("document_get on a missing collection")
            .is_none()
    );
    db.shutdown().await;
}

/// Same process: pagedb lets an observer open beside the writer that holds
/// the store's writer lock.
#[tokio::test]
async fn read_only_open_runs_beside_a_live_writer_in_the_same_process() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    let writer = Database::open_at_path_with_config(&path, passphrase(), config(false))
        .await
        .expect("writer");
    seed(&writer).await;

    let reader = read_only(&path, passphrase(), false).await;
    check_reads(&reader).await;

    // The reader blocks no writer, and its view stays fixed at open.
    writer
        .document_put("notes", text_doc("n9", "written after the read-only open"))
        .await
        .expect("writer keeps writing");
    writer.flush().await.expect("writer keeps flushing");
    assert!(
        reader
            .document_get("notes", "n9")
            .await
            .expect("document get")
            .is_none()
    );
    let refused = reader
        .document_put("notes", text_doc("n10", "refused"))
        .await
        .expect_err("reader refuses writes");
    assert!(is_read_only(&refused), "{refused}");

    reader.shutdown().await;
    drop(reader);
    writer.shutdown().await;
}

#[tokio::test]
async fn read_only_open_of_a_local_only_store_reads_its_rows() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    written_store(&path, Encryption::Plaintext, false).await;
    let before = snapshot(parent.path());

    let db = read_only(&path, Encryption::Plaintext, false).await;
    check_reads(&db).await;
    db.shutdown().await;
    drop(db);
    assert_eq!(snapshot(parent.path()), before);
}

/// A sync store holds Loro checkpoints. A read-only open runs local-only, so
/// it converts the collections to rows in memory and writes nothing.
#[tokio::test]
async fn read_only_open_converts_a_sync_store_in_memory_only() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    written_store(&path, Encryption::Plaintext, true).await;
    let before = snapshot(parent.path());

    for sync_enabled in [true, false] {
        let db = read_only(&path, Encryption::Plaintext, sync_enabled).await;
        check_reads(&db).await;
        db.shutdown().await;
        drop(db);
        assert_eq!(
            snapshot(parent.path()),
            before,
            "the conversion stays in memory"
        );
    }

    // A writable sync open still finds the store in its Loro form.
    let writable = Database::open_at_path_with_config(&path, Encryption::Plaintext, config(true))
        .await
        .expect("writable reopen");
    check_reads(&writable).await;
    writable.shutdown().await;
}

#[tokio::test]
async fn a_read_only_open_of_a_store_without_an_identity_needs_a_writable_open() {
    let parent = tempfile::tempdir().expect("tempdir");
    let path = parent.path().join("store.ndb");
    // The storage alone creates the pagedb store but no Lite identity.
    let storage = PagedbStorageDefault::open(&path, Encryption::Plaintext)
        .await
        .expect("storage");
    drop(storage);
    let before = snapshot(parent.path());

    let error = Database::open_read_only(&path, Encryption::Plaintext, config(false))
        .await
        .err()
        .expect("read-only open refuses");
    assert_eq!(error.code(), ErrorCode::OBJECT_NOT_READY, "{error}");
    assert_eq!(snapshot(parent.path()), before);
}
