// SPDX-License-Identifier: Apache-2.0

//! Source receipts also resolve the one outbound FTS participant.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use nodedb_client::NodeDb;
use nodedb_types::document::Document;
use nodedb_types::{Namespace, Value};

use crate::nodedb::{LockExt, SyncGate};
use crate::storage::engine::StorageEngine;
use crate::{LiteConfig, NodeDbLite, PagedbStorageMem};

use crate::query::test_storage::{HistoryFaultControl, HistoryFaultStorage};

type Database = NodeDbLite<HistoryFaultStorage>;

async fn open() -> (Arc<Database>, Arc<HistoryFaultControl>) {
    let control = Arc::new(HistoryFaultControl::default());
    let db = NodeDbLite::open_with_config(
        HistoryFaultStorage {
            inner: PagedbStorageMem::open_in_memory().await.unwrap(),
            mode: Arc::clone(&control),
        },
        LiteConfig {
            auto_flush_ms: 0,
            sync_enabled: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    db.execute_sql(
        "CREATE COLLECTION docs WITH (crdt=true, bitemporal=true)",
        &[],
    )
    .await
    .unwrap();
    (db, control)
}

fn document() -> Document {
    let mut document = Document::new("d");
    document.set("body", Value::String("source text".into()));
    document.set("rank", Value::Integer(17));
    document
}

async fn pending(db: &Database) -> Vec<(Vec<u8>, crate::sync::PendingFtsIndex)> {
    db.fts_outbound
        .as_ref()
        .unwrap()
        .drain_indexes(20)
        .await
        .unwrap()
}

async fn high_water(db: &Database) -> u64 {
    let bytes = db
        .storage
        .get(Namespace::Meta, b"sync.fts_batch_id")
        .await
        .unwrap()
        .unwrap();
    u64::from_be_bytes(bytes.try_into().unwrap())
}

fn assert_absent(db: &Database) {
    assert!(!db.crdt.lock_or_recover().exists("docs", "d"));
    let hits = db
        .fts_state
        .manager
        .lock_or_recover()
        .search("docs", "", "source", 10, &Default::default())
        .unwrap();
    assert!(hits.is_empty());
}

#[tokio::test]
async fn source_text_fields_share_one_receipt_with_staged_predecessors() {
    let (db, _) = open().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue.stage_delete("old", "gone").unwrap();
    db.document_put("docs", document()).await.unwrap();
    let indexes = pending(&db).await;
    assert_eq!(indexes.len(), 1);
    let entry = &indexes[0].1;
    assert_eq!(entry.collection, "docs");
    assert_eq!(entry.doc_id, "d");
    assert_eq!(entry.fields, vec![("body".into(), "source text".into())]);
    let deletes = queue.drain_deletes(20).await.unwrap();
    assert_eq!(deletes.len(), 1);
    assert!(deletes[0].1.batch_id < entry.batch_id);
    assert_eq!(high_water(&db).await, entry.batch_id);
    db.shutdown().await;
}

#[tokio::test]
async fn ordinary_staging_during_source_io_preserves_later_high_water() {
    let (db, control) = open().await;
    control.store(2, Ordering::SeqCst);
    let mut source = Box::pin(db.document_put("docs", document()));
    tokio::select! {
        _ = control.entered() => {},
        result = &mut source => panic!("source completed before pause: {result:?}"),
    }
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index(
            "later",
            "ordinary",
            vec![("body".into(), "later text".into())],
        )
        .unwrap();
    control.resume();
    source.await.unwrap();
    let first_water = high_water(&db).await;
    queue.flush_staging().await.unwrap();
    let entries = pending(&db).await;
    let later = entries
        .iter()
        .find(|(_, entry)| entry.doc_id == "ordinary")
        .unwrap();
    assert!(later.1.batch_id > first_water);
    assert_eq!(high_water(&db).await, later.1.batch_id);
    db.document_put("docs", document()).await.unwrap();
    assert!(high_water(&db).await > later.1.batch_id);
    db.shutdown().await;
}

#[tokio::test]
async fn cancellation_before_handoff_releases_private_queue_reservations() {
    let (db, control) = open().await;
    control.store(4, Ordering::SeqCst);
    let mut source = Box::pin(db.document_put("docs", document()));
    tokio::select! {
        _ = control.entered() => {},
        result = &mut source => panic!("source completed before pause: {result:?}"),
    }
    drop(source);
    assert_absent(&db);
    assert!(pending(&db).await.is_empty());
    control.store(0, Ordering::SeqCst);
    db.document_put("docs", document()).await.unwrap();
    assert_eq!(pending(&db).await.len(), 1);
    db.shutdown().await;
}

#[tokio::test]
async fn cancellation_after_handoff_preserves_source_and_queue_publication() {
    let (db, control) = open().await;
    control.store(2, Ordering::SeqCst);
    let mut source = Box::pin(db.document_put("docs", document()));
    tokio::select! {
        _ = control.entered() => {},
        result = &mut source => panic!("source completed before pause: {result:?}"),
    }
    drop(source);
    control.resume();
    tokio::time::timeout(Duration::from_secs(5), async {
        while !db.crdt.lock_or_recover().exists("docs", "d") {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert!(db.crdt.lock_or_recover().exists("docs", "d"));
    assert_eq!(pending(&db).await.len(), 1);
    db.shutdown().await;
}

#[tokio::test]
async fn definite_abort_keeps_staged_predecessors_and_publishes_no_source_entry() {
    let (db, control) = open().await;
    let queue = db.fts_outbound.as_ref().unwrap();
    queue
        .stage_index("prior", "p", vec![("body".into(), "prior text".into())])
        .unwrap();
    control.store(1, Ordering::SeqCst);
    assert!(db.document_put("docs", document()).await.is_err());
    assert_absent(&db);
    control.store(0, Ordering::SeqCst);
    queue.flush_staging().await.unwrap();
    let entries = pending(&db).await;
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].1.doc_id, "p");
    db.shutdown().await;
}

#[tokio::test]
async fn unknown_close_abandons_source_candidates_and_keeps_queue_fenced() {
    let (db, control) = open().await;
    control.store(5, Ordering::SeqCst);
    assert!(db.document_put("docs", document()).await.is_err());
    assert_absent(&db);
    let queue = db.fts_outbound.as_ref().unwrap();
    assert!(queue.stage_delete("docs", "later").is_err());
    db.shutdown().await;
    assert_absent(&db);
    assert!(queue.stage_delete("docs", "later").is_err());
}

struct LocalOnly;
impl SyncGate for LocalOnly {
    fn should_sync(&self, _collection: &str, _fields: &HashMap<String, Value>) -> bool {
        false
    }
}

#[tokio::test]
async fn private_source_text_never_enters_outbound_queue() {
    let (db, control) = open().await;
    db.set_sync_gate(Arc::new(LocalOnly));
    control.store(2, Ordering::SeqCst);
    let mut source = Box::pin(db.document_put("docs", document()));
    tokio::select! {
        _ = control.entered() => {},
        result = &mut source => panic!("source completed before pause: {result:?}"),
    }
    db.set_sync_gate(Arc::new(AllowSync));
    control.resume();
    source.await.unwrap();
    assert!(pending(&db).await.is_empty());
    let hits = db
        .fts_state
        .manager
        .lock_or_recover()
        .search("docs", "", "source", 10, &Default::default())
        .unwrap();
    assert_eq!(hits.len(), 1);
    db.shutdown().await;
}

struct AllowSync;
impl SyncGate for AllowSync {
    fn should_sync(&self, _collection: &str, _fields: &HashMap<String, Value>) -> bool {
        true
    }
}
