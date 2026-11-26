// SPDX-License-Identifier: Apache-2.0

//! Local-only mode for schemaless documents (`sync_enabled == false`).
//!
//! A local-only store queues no document change and keeps no document
//! history on disk. Each document is one row holding its current value. The
//! tests scan every key of every namespace through the storage engine, so a
//! trace left in any namespace fails them.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::engine::crdt::CrdtEngine;
use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, StorageEngine};
use nodedb_types::Namespace;
use nodedb_types::document::Document;
use nodedb_types::result::QueryResult;
use nodedb_types::value::Value;

const STALE_BYTES: &[u8] = b"stale-bytes-1f6e0c9a5b7d3e21";
const FRESH_BYTES: &[u8] = b"fresh-bytes-8a2c4e6f0b1d3a57";
const DOOMED_API: &str = "doomed-api-c41f2b";
const DOOMED_SQL: &str = "doomed-sql-7e93d0";
/// Key prefix of the stored rows of `notes`: the prefix, the name length as
/// u32 big-endian, then the name.
const NOTES_ROWS: &[u8] = b"local_row:\x00\x00\x00\x05notes";

async fn open(path: &std::path::Path, sync_enabled: bool) -> Arc<NodeDbLite<PagedbStorageDefault>> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    NodeDbLite::open_with_config(
        storage,
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled,
            ..LiteConfig::default()
        },
    )
    .await
    .expect("open db")
}

async fn sql<S: StorageEngine>(db: &NodeDbLite<S>, query: &str) -> QueryResult {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"))
}

/// Every `(namespace, key, value)` the store holds.
async fn scan_all(path: &std::path::Path) -> Vec<(Namespace, Vec<u8>, Vec<u8>)> {
    let storage = PagedbStorageDefault::open(path, Encryption::Plaintext)
        .await
        .expect("open storage");
    let mut entries = Vec::new();
    for namespace in (0..=u8::MAX).filter_map(Namespace::from_u8) {
        for (key, value) in storage.scan_prefix(namespace, b"").await.expect("scan") {
            entries.push((namespace, key, value));
        }
    }
    entries
}

fn holds(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

/// Every entry whose key or value holds `needle`.
fn traces(entries: &[(Namespace, Vec<u8>, Vec<u8>)], needle: &[u8]) -> Vec<(Namespace, String)> {
    entries
        .iter()
        .filter(|(_, key, value)| holds(key, needle) || holds(value, needle))
        .map(|(namespace, key, _)| (*namespace, String::from_utf8_lossy(key).into_owned()))
        .collect()
}

fn keys_with_prefix(
    entries: &[(Namespace, Vec<u8>, Vec<u8>)],
    namespace: Namespace,
    prefix: &[u8],
) -> usize {
    entries
        .iter()
        .filter(|(ns, key, _)| *ns == namespace && key.starts_with(prefix))
        .count()
}

fn bytes_doc(id: &str, bytes: &[u8]) -> Document {
    let mut document = Document::new(id);
    document.set("blob", Value::Bytes(bytes.to_vec()));
    document.set("label", Value::String("label".into()));
    document
}

fn text_doc(id: &str, body: &str) -> Document {
    let mut document = Document::new(id);
    document.set("body", Value::String(body.to_owned()));
    document
}

/// API and SQL writes, updates and deletes against `notes`.
async fn write_history(db: &NodeDbLite<PagedbStorageDefault>) {
    sql(db, "CREATE COLLECTION notes").await;
    db.document_put("notes", bytes_doc("kept-api", STALE_BYTES))
        .await
        .expect("put");
    db.document_put("notes", bytes_doc("kept-api", FRESH_BYTES))
        .await
        .expect("update");
    db.document_put("notes", bytes_doc(DOOMED_API, STALE_BYTES))
        .await
        .expect("put doomed");
    db.document_delete("notes", DOOMED_API)
        .await
        .expect("delete");
    sql(
        db,
        "INSERT INTO notes (id, body) VALUES ('kept-sql', 'first'), ('doomed-sql-7e93d0', 'gone')",
    )
    .await;
    sql(db, "UPDATE notes SET body = 'second' WHERE id = 'kept-sql'").await;
    sql(db, &format!("DELETE FROM notes WHERE id = '{DOOMED_SQL}'")).await;
}

async fn assert_current(db: &NodeDbLite<PagedbStorageDefault>) {
    let kept = db
        .document_get("notes", "kept-api")
        .await
        .expect("get")
        .expect("kept document");
    assert_eq!(
        kept.fields.get("blob"),
        Some(&Value::Bytes(FRESH_BYTES.to_vec()))
    );
    assert!(
        db.document_get("notes", DOOMED_API)
            .await
            .expect("get")
            .is_none()
    );
    assert!(
        db.document_get("notes", DOOMED_SQL)
            .await
            .expect("get")
            .is_none()
    );
    let result = sql(db, "SELECT id, body FROM notes WHERE id = 'kept-sql'").await;
    assert_eq!(result.rows.len(), 1, "{result:?}");
    assert!(
        result.rows[0].contains(&Value::String("second".into())),
        "{result:?}"
    );
}

#[tokio::test]
async fn local_only_writes_queue_no_delta() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("queue.pagedb");
    let db = open(&path, false).await;
    write_history(&db).await;
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());
    db.flush().await.expect("flush");
    assert_eq!(db.crdt_delta_write_count(), 0);
    assert_eq!(db.crdt_snapshot_export_count(), 0);
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    assert_eq!(keys_with_prefix(&entries, Namespace::Crdt, b"delta:"), 0);
    assert_eq!(
        keys_with_prefix(&entries, Namespace::Crdt, b"crdt:pending_deltas"),
        0
    );
    assert_eq!(
        keys_with_prefix(
            &entries,
            Namespace::LoroState,
            CrdtEngine::snapshot_key_prefix()
        ),
        0
    );
    assert_eq!(
        keys_with_prefix(
            &entries,
            Namespace::LoroState,
            CrdtEngine::state_delta_key_prefix()
        ),
        0
    );
    assert_eq!(
        keys_with_prefix(&entries, Namespace::LoroState, NOTES_ROWS),
        2
    );
}

#[tokio::test]
async fn updated_and_deleted_documents_leave_no_trace() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("traces.pagedb");
    let db = open(&path, false).await;
    write_history(&db).await;
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    assert!(
        !traces(&entries, FRESH_BYTES).is_empty(),
        "the scan reads the stored rows"
    );
    for needle in [STALE_BYTES, DOOMED_API.as_bytes(), DOOMED_SQL.as_bytes()] {
        let found = traces(&entries, needle);
        assert!(
            found.is_empty(),
            "'{}' is still stored: {found:?}",
            String::from_utf8_lossy(needle)
        );
    }

    let db = open(&path, false).await;
    assert_current(&db).await;
    db.shutdown().await;
}

#[tokio::test]
async fn switching_sync_to_local_only_keeps_current_documents() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("to_local.pagedb");
    let db = open(&path, true).await;
    write_history(&db).await;
    assert!(!db.pending_crdt_deltas().expect("pending").is_empty());
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);
    let entries = scan_all(&path).await;
    assert!(
        keys_with_prefix(
            &entries,
            Namespace::LoroState,
            CrdtEngine::snapshot_key_prefix()
        ) > 0
    );
    assert!(keys_with_prefix(&entries, Namespace::Crdt, b"delta:") > 0);

    let db = open(&path, false).await;
    assert_current(&db).await;
    assert!(db.pending_crdt_deltas().expect("pending").is_empty());
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    for prefix in [
        CrdtEngine::snapshot_key_prefix(),
        CrdtEngine::state_delta_key_prefix(),
    ] {
        assert_eq!(keys_with_prefix(&entries, Namespace::LoroState, prefix), 0);
    }
    assert_eq!(keys_with_prefix(&entries, Namespace::Crdt, b"delta:"), 0);
    assert_eq!(
        keys_with_prefix(&entries, Namespace::Crdt, b"crdt:pending_deltas"),
        0
    );
    assert_eq!(
        keys_with_prefix(&entries, Namespace::LoroState, NOTES_ROWS),
        2
    );
    for (namespace, key, value) in &entries {
        if matches!(namespace, Namespace::LoroState | Namespace::Crdt) {
            for needle in [STALE_BYTES, DOOMED_API.as_bytes(), DOOMED_SQL.as_bytes()] {
                assert!(
                    !holds(key, needle) && !holds(value, needle),
                    "the converted store keeps '{}' under '{}'",
                    String::from_utf8_lossy(needle),
                    String::from_utf8_lossy(key)
                );
            }
        }
    }

    let db = open(&path, false).await;
    assert_current(&db).await;
    db.document_put("notes", text_doc("after", "local"))
        .await
        .expect("local-only write");
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);
    let db = open(&path, false).await;
    assert_current(&db).await;
    assert!(
        db.document_get("notes", "after")
            .await
            .expect("get")
            .is_some()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn switching_local_only_to_sync_keeps_current_documents() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("to_sync.pagedb");
    let db = open(&path, false).await;
    write_history(&db).await;
    let local_peer = db.peer_id();
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);

    let db = open(&path, true).await;
    assert_current(&db).await;
    assert_ne!(db.peer_id(), local_peer, "the converted store authors anew");
    let queued: Vec<String> = db
        .pending_crdt_deltas()
        .expect("pending")
        .into_iter()
        .filter(|delta| delta.collection == "notes")
        .map(|delta| delta.document_id)
        .collect();
    assert!(queued.contains(&"kept-api".to_string()), "{queued:?}");
    assert!(queued.contains(&"kept-sql".to_string()), "{queued:?}");
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    assert_eq!(
        keys_with_prefix(&entries, Namespace::LoroState, b"local_row:"),
        0
    );
    assert_eq!(
        keys_with_prefix(&entries, Namespace::LoroState, b"local_collection:"),
        0
    );
    assert!(
        keys_with_prefix(
            &entries,
            Namespace::LoroState,
            CrdtEngine::snapshot_key_prefix()
        ) > 0
    );

    let db = open(&path, true).await;
    assert_current(&db).await;
    db.document_put("notes", text_doc("after", "synced"))
        .await
        .expect("sync write");
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);
    let db = open(&path, true).await;
    assert_current(&db).await;
    assert!(
        db.document_get("notes", "after")
            .await
            .expect("get")
            .is_some()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn an_empty_collection_survives_reopen_in_local_only_mode() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("empty.pagedb");
    let db = open(&path, false).await;
    db.document_put("lonely", text_doc("solo-5b8e1c", "row"))
        .await
        .expect("put");
    db.document_delete("lonely", "solo-5b8e1c")
        .await
        .expect("delete");
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    assert!(
        traces(&entries, b"solo-5b8e1c")
            .iter()
            .all(|(namespace, _)| *namespace != Namespace::LoroState),
        "the deleted row is gone from the document store"
    );
    assert_eq!(
        keys_with_prefix(&entries, Namespace::LoroState, b"local_collection:lonely"),
        1
    );
    let db = open(&path, false).await;
    let result = sql(&db, "SELECT id FROM lonely").await;
    assert!(result.rows.is_empty(), "{result:?}");
    db.shutdown().await;
}

/// A document synced at `v1`, updated to `v2` in local-only mode, then
/// synced again. Origin's `v1` must not win the merge on either side.
#[tokio::test]
async fn re_enabled_sync_keeps_the_local_only_value_over_origin() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("resync.pagedb");
    let mut origin = CrdtEngine::new(4242).expect("origin");

    let db = open(&path, true).await;
    for n in 0..40 {
        db.document_put("notes", text_doc("shared", &format!("draft {n}")))
            .await
            .expect("draft");
    }
    db.document_put("notes", text_doc("shared", "v1"))
        .await
        .expect("v1");
    for delta in db.pending_crdt_deltas().expect("pending") {
        origin
            .import_remote(&delta.collection, &delta.delta_bytes)
            .expect("origin import");
    }
    db.shutdown().await;
    drop(db);

    let db = open(&path, false).await;
    db.document_put("notes", text_doc("shared", "v2"))
        .await
        .expect("v2");
    db.shutdown().await;
    drop(db);

    let db = open(&path, true).await;
    for delta in db.pending_crdt_deltas().expect("pending") {
        origin
            .import_remote(&delta.collection, &delta.delta_bytes)
            .expect("origin import of the rebuilt rows");
    }
    assert_eq!(
        origin.read_field("notes", "shared", "body"),
        Some(loro::LoroValue::String("v2".into())),
        "Origin keeps the local-only value"
    );
    let origin_state = origin.export_snapshot("notes").expect("origin snapshot");
    db.import_remote_deltas("notes", &origin_state, &[])
        .await
        .expect("merge Origin");
    let shared = db
        .document_get("notes", "shared")
        .await
        .expect("get")
        .expect("shared document");
    assert_eq!(shared.fields.get("body"), Some(&Value::String("v2".into())));
    db.shutdown().await;
}
