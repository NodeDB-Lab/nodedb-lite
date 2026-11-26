// SPDX-License-Identifier: Apache-2.0

//! `NodeDbLite::document_purge` on an on-disk store.
//!
//! Each test purges one document of a bitemporal collection that carries a
//! search index, a secondary index and a vector field. It then flushes,
//! reopens, and scans every key and value of every namespace through the
//! storage engine for any value or id of the purged document.

use std::sync::Arc;

use nodedb_client::NodeDb;
use nodedb_lite::{Encryption, LiteConfig, NodeDbLite, PagedbStorageDefault, StorageEngine};
use nodedb_types::Namespace;
use nodedb_types::document::Document;
use nodedb_types::error::ErrorCode;
use nodedb_types::text_search::TextSearchParams;
use nodedb_types::value::Value;

const PURGED: &str = "purged-doc-3f81c2";
const KEPT: &str = "kept-doc-9a04be";
const FIRST_BODY: &str = "erasablefirstbody";
const SECOND_BODY: &str = "erasablesecondbody";
const TAG: &str = "erasabletagvalue";
const KEPT_BODY: &str = "keptneighbourbody";
const VECTOR: [f32; 3] = [1234.5678, -8765.432, 0.000_123_4];
const KEPT_VECTOR: [f32; 3] = [1.0, 2.0, 3.0];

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

async fn sql(db: &NodeDbLite<PagedbStorageDefault>, query: &str) {
    db.execute_sql(query, &[])
        .await
        .unwrap_or_else(|e| panic!("{query}: {e}"));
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

/// The namespace and key of every entry whose key or value holds `needle`.
fn traces(entries: &[(Namespace, Vec<u8>, Vec<u8>)], needle: &[u8]) -> Vec<(Namespace, String)> {
    entries
        .iter()
        .filter(|(_, key, value)| holds(key, needle) || holds(value, needle))
        .map(|(namespace, key, _)| (*namespace, String::from_utf8_lossy(key).into_owned()))
        .collect()
}

fn now_ms() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock after the epoch");
    i64::try_from(elapsed.as_millis()).expect("milliseconds fit i64")
}

fn vector_bytes(vector: &[f32]) -> Vec<u8> {
    vector
        .iter()
        .flat_map(|value| value.to_le_bytes())
        .collect()
}

/// Every value the purged document held, as stored bytes.
fn purged_values() -> Vec<Vec<u8>> {
    vec![
        FIRST_BODY.as_bytes().to_vec(),
        SECOND_BODY.as_bytes().to_vec(),
        TAG.as_bytes().to_vec(),
        vector_bytes(&VECTOR),
    ]
}

fn doc(id: &str, body: &str, tag: &str) -> Document {
    let mut document = Document::new(id);
    document.set("body", Value::String(body.to_owned()));
    document.set("tag", Value::String(tag.to_owned()));
    document
}

/// A bitemporal collection with a search index, a secondary index and a
/// vector field. The purged document has two versions and a vector.
async fn seed(db: &NodeDbLite<PagedbStorageDefault>) {
    sql(db, "CREATE COLLECTION docs WITH (bitemporal=true)").await;
    sql(db, "CREATE SEARCH INDEX ON docs(body)").await;
    sql(db, "CREATE INDEX docs_tag ON docs (tag)").await;
    db.document_put("docs", doc(PURGED, FIRST_BODY, TAG))
        .await
        .expect("put");
    db.document_put("docs", doc(PURGED, SECOND_BODY, TAG))
        .await
        .expect("update");
    db.document_put("docs", doc(KEPT, KEPT_BODY, "kepttag"))
        .await
        .expect("put kept");
    db.vector_insert("docs", PURGED, &VECTOR, None)
        .await
        .expect("vector");
    db.vector_insert("docs", KEPT, &KEPT_VECTOR, None)
        .await
        .expect("kept vector");
}

/// Purge the document, then require it gone from every read path.
async fn purge_and_check_reads(db: &NodeDbLite<PagedbStorageDefault>) {
    let outcome = db.document_purge("docs", PURGED).await.expect("purge");
    assert!(outcome.document, "{outcome:?}");
    assert!(outcome.history_versions >= 2, "{outcome:?}");
    assert!(outcome.index_entries >= 1, "{outcome:?}");
    assert_eq!(outcome.vector_indexes, 1, "{outcome:?}");
    assert!(outcome.text, "{outcome:?}");
    assert!(outcome.compaction.vector_nodes_removed >= 1, "{outcome:?}");
    assert_current(db).await;
}

/// The purged document is gone from every read path. The kept one stays.
async fn assert_current(db: &NodeDbLite<PagedbStorageDefault>) {
    assert!(
        db.document_get("docs", PURGED)
            .await
            .expect("get")
            .is_none()
    );
    assert!(db.document_get("docs", KEPT).await.expect("get").is_some());
    let as_of = db
        .document_get_as_of("docs", PURGED, Some(now_ms()), None)
        .await
        .expect("as of");
    assert!(as_of.is_none(), "no past version stays: {as_of:?}");
    for body in [FIRST_BODY, SECOND_BODY] {
        let hits = db
            .text_search("docs", "", body, 10, TextSearchParams::default(), None)
            .await
            .expect("text search");
        assert!(hits.is_empty(), "text '{body}' stays: {hits:?}");
    }
    let tagged = db
        .execute_sql(&format!("SELECT id FROM docs WHERE tag = '{TAG}'"), &[])
        .await
        .expect("index read");
    assert!(tagged.rows.is_empty(), "{tagged:?}");
    let nearest = db
        .vector_search("docs", &VECTOR, 5, None, None)
        .await
        .expect("vector search");
    assert!(nearest.iter().all(|hit| hit.id != PURGED), "{nearest:?}");
    assert!(nearest.iter().any(|hit| hit.id == KEPT), "{nearest:?}");
}

#[tokio::test]
async fn a_local_only_purge_leaves_no_trace() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("purge.pagedb");
    let db = open(&path, false).await;
    seed(&db).await;
    db.flush().await.expect("flush");
    purge_and_check_reads(&db).await;
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    assert!(
        !traces(&entries, KEPT_BODY.as_bytes()).is_empty(),
        "the scan reads the stored rows"
    );
    let mut needles = purged_values();
    needles.push(PURGED.as_bytes().to_vec());
    for needle in needles {
        let found = traces(&entries, &needle);
        assert!(
            found.is_empty(),
            "'{}' is still stored: {found:?}",
            String::from_utf8_lossy(&needle)
        );
    }

    let db = open(&path, false).await;
    assert_current(&db).await;
    db.shutdown().await;
}

/// Sync mode keeps the document id inside the Loro document, which a merge
/// needs, and the deletes queued for Origin. The old values stay only in the
/// local Loro history, until a history compaction at a frontier Origin
/// acknowledged.
#[tokio::test]
async fn a_sync_purge_keeps_only_what_merges_need() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("purge-sync.pagedb");
    let db = open(&path, true).await;
    seed(&db).await;
    // Origin holds every write so far.
    for delta in db.pending_crdt_deltas().expect("pending") {
        db.acknowledge_deltas(delta.mutation_id).expect("ack");
    }
    db.flush().await.expect("flush");
    purge_and_check_reads(&db).await;
    // Origin acknowledges the purge.
    for delta in db.pending_crdt_deltas().expect("pending") {
        db.acknowledge_deltas(delta.mutation_id).expect("ack");
    }
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);

    let entries = scan_all(&path).await;
    assert!(
        !traces(&entries, KEPT_BODY.as_bytes()).is_empty(),
        "the scan reads the stored rows"
    );
    for needle in purged_values() {
        let found: Vec<_> = traces(&entries, &needle)
            .into_iter()
            .filter(|(namespace, _)| *namespace != Namespace::LoroState)
            .collect();
        assert!(
            found.is_empty(),
            "'{}' is stored outside the Loro history: {found:?}",
            String::from_utf8_lossy(&needle)
        );
    }
    let ids: Vec<_> = traces(&entries, PURGED.as_bytes())
        .into_iter()
        .filter(|(namespace, _)| {
            !matches!(
                namespace,
                Namespace::LoroState | Namespace::VectorDeletePending | Namespace::FtsDeletePending
            )
        })
        .collect();
    assert!(ids.is_empty(), "the id is stored elsewhere: {ids:?}");

    let db = open(&path, true).await;
    assert_current(&db).await;
    db.shutdown().await;
}

/// An API delete removes the document's vector in the same commit, as a SQL
/// DELETE does. After a reopen the vector is still absent.
#[tokio::test]
async fn a_document_delete_removes_its_vector() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("delete.pagedb");
    let db = open(&path, false).await;
    seed(&db).await;
    db.document_delete("docs", PURGED).await.expect("delete");
    let nearest = db
        .vector_search("docs", &VECTOR, 5, None, None)
        .await
        .expect("vector search");
    assert!(nearest.iter().all(|hit| hit.id != PURGED), "{nearest:?}");
    assert!(nearest.iter().any(|hit| hit.id == KEPT), "{nearest:?}");
    db.flush().await.expect("flush");
    db.shutdown().await;
    drop(db);

    let db = open(&path, false).await;
    let nearest = db
        .vector_search("docs", &VECTOR, 5, None, None)
        .await
        .expect("vector search after reopen");
    assert!(nearest.iter().all(|hit| hit.id != PURGED), "{nearest:?}");
    assert!(nearest.iter().any(|hit| hit.id == KEPT), "{nearest:?}");
    db.shutdown().await;
}

#[tokio::test]
async fn purging_an_absent_document_removes_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("absent.pagedb"), false).await;
    seed(&db).await;
    let outcome = db
        .document_purge("docs", "never-written")
        .await
        .expect("purge");
    assert!(!outcome.removed_anything(), "{outcome:?}");
    assert!(
        db.document_get("docs", PURGED)
            .await
            .expect("get")
            .is_some()
    );
    db.shutdown().await;
}

#[tokio::test]
async fn purging_inside_a_transaction_block_returns_the_block_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let db = open(&dir.path().join("block.pagedb"), false).await;
    seed(&db).await;
    let mut session = db.session();
    session.execute_sql("BEGIN", &[]).await.expect("begin");
    session
        .execute_sql(
            "INSERT INTO docs (id, body) VALUES ('inside', 'block')",
            &[],
        )
        .await
        .expect("insert");
    let error = db
        .document_purge("docs", PURGED)
        .await
        .expect_err("a purge inside the block is refused");
    assert_eq!(
        error.code(),
        ErrorCode::INVALID_TRANSACTION_STATE,
        "{error}"
    );
    session
        .execute_sql("ROLLBACK", &[])
        .await
        .expect("rollback");
    drop(session);
    assert!(
        db.document_get("docs", PURGED)
            .await
            .expect("get")
            .is_some()
    );
    db.document_purge("docs", PURGED)
        .await
        .expect("a purge after the block runs");
    db.shutdown().await;
}
